use futures_util::{SinkExt, StreamExt};
use reqwest::header::{HeaderMap, HeaderValue, AUTHORIZATION, CONTENT_TYPE};
use serde::de::{Deserialize as _, Deserializer, IgnoredAny, SeqAccess, Visitor};
use serde::Deserialize;
use std::borrow::Cow;
use std::env;
use std::fmt;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::protocol::Message;

const TARGET_BOT_ID: &str = "1455953889118523535";
const GATEWAY_URL: &str = "wss://gateway.discord.gg/?v=9&encoding=json";
const INTERACTION_URL: &str = "https://discord.com/api/v9/interactions";
const HB_NULL: &str = r#"{"op":1,"d":null}"#;

struct FirstOnly<T>(Option<T>);

impl<T> Default for FirstOnly<T> {
    #[inline]
    fn default() -> Self {
        Self(None)
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for FirstOnly<T> {
    #[inline]
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct FirstVisitor<T>(PhantomData<T>);

        impl<'de, T: Deserialize<'de>> Visitor<'de> for FirstVisitor<T> {
            type Value = FirstOnly<T>;

            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a sequence")
            }

            #[inline]
            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let first = seq.next_element()?;
                while seq.next_element::<IgnoredAny>()?.is_some() {}
                Ok(FirstOnly(first))
            }
        }

        deserializer.deserialize_seq(FirstVisitor(PhantomData))
    }
}

#[derive(Deserialize)]
struct GatewayHeader<'a> {
    op: u8,
    s: Option<i64>,
    #[serde(borrow)]
    t: Option<Cow<'a, str>>,
}

#[derive(Deserialize)]
struct HelloData {
    heartbeat_interval: u64,
}

#[derive(Deserialize)]
struct HelloEnvelope {
    d: Option<HelloData>,
}

#[derive(Deserialize)]
struct ReadyData<'a> {
    #[serde(borrow)]
    session_id: Cow<'a, str>,
}

#[derive(Deserialize)]
struct ReadyEnvelope<'a> {
    #[serde(borrow)]
    d: Option<ReadyData<'a>>,
}

#[derive(Deserialize)]
struct AuthorRef<'a> {
    #[serde(borrow)]
    id: Option<Cow<'a, str>>,
}

#[derive(Deserialize)]
struct ComponentItem<'a> {
    #[serde(borrow)]
    custom_id: Option<Cow<'a, str>>,
    #[serde(borrow)]
    application_id: Option<Cow<'a, str>>,
}

#[derive(Deserialize)]
struct ActionRow<'a> {
    #[serde(default, borrow)]
    components: FirstOnly<ComponentItem<'a>>,
}

#[derive(Deserialize)]
struct MessageCreateData<'a> {
    #[serde(borrow)]
    id: Option<Cow<'a, str>>,
    #[serde(borrow)]
    channel_id: Option<Cow<'a, str>>,
    #[serde(borrow)]
    guild_id: Option<Cow<'a, str>>,
    #[serde(borrow)]
    application_id: Option<Cow<'a, str>>,
    #[serde(borrow)]
    author: Option<AuthorRef<'a>>,
    #[serde(default, borrow)]
    components: FirstOnly<ActionRow<'a>>,
}

#[derive(Deserialize)]
struct MessageCreateEnvelope<'a> {
    #[serde(borrow)]
    d: Option<MessageCreateData<'a>>,
}

#[inline]
fn push_json_escaped(out: &mut Vec<u8>, s: &str) {
    out.push(b'"');
    for &b in s.as_bytes() {
        match b {
            b'"' => out.extend_from_slice(br#"\""#),
            b'\\' => out.extend_from_slice(br#"\\"#),
            b'\n' => out.extend_from_slice(br#"\n"#),
            b'\r' => out.extend_from_slice(br#"\r"#),
            b'\t' => out.extend_from_slice(br#"\t"#),
            _ => out.push(b),
        }
    }
    out.push(b'"');
}

#[inline]
fn dispatch_fast(raw_bytes: &[u8], session_id: &str, client: &reqwest::Client) {
    let Ok(env_msg) = serde_json::from_slice::<MessageCreateEnvelope<'_>>(raw_bytes) else {
        return;
    };
    let Some(msg) = env_msg.d else {
        return;
    };

    if msg.author.as_ref().and_then(|a| a.id.as_deref()) != Some(TARGET_BOT_ID) {
        return;
    }

    let Some(comp) = msg.components.0.as_ref().and_then(|r| r.components.0.as_ref()) else {
        return;
    };
    let (Some(custom_id), Some(message_id), Some(channel_id)) = (
        comp.custom_id.as_deref(),
        msg.id.as_deref(),
        msg.channel_id.as_deref(),
    ) else {
        return;
    };

    let app_id = comp
        .application_id
        .as_deref()
        .or(msg.application_id.as_deref())
        .unwrap_or(TARGET_BOT_ID);
    let guild_id = msg.guild_id.as_deref().unwrap_or("");

    let mut body = Vec::with_capacity(300 + custom_id.len());
    body.extend_from_slice(br#"{"type":3,"application_id":""#);
    body.extend_from_slice(app_id.as_bytes());
    body.extend_from_slice(br#"","guild_id":""#);
    body.extend_from_slice(guild_id.as_bytes());
    body.extend_from_slice(br#"","channel_id":""#);
    body.extend_from_slice(channel_id.as_bytes());
    body.extend_from_slice(br#"","message_id":""#);
    body.extend_from_slice(message_id.as_bytes());
    body.extend_from_slice(br#"","session_id":""#);
    body.extend_from_slice(session_id.as_bytes());
    body.extend_from_slice(br#"","data":{"component_type":2,"custom_id":"#);
    push_json_escaped(&mut body, custom_id);
    body.extend_from_slice(b"}}");

    let client = client.clone();
    tokio::spawn(async move {
        let _ = client.post(INTERACTION_URL).body(body).send().await;
    });
}

#[inline]
fn make_hb_payload(seq: i64) -> String {
    if seq == -1 {
        HB_NULL.to_string()
    } else {
        format!(r#"{{"op":1,"d":{}}}"#, seq)
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let token = match env::var("TOKEN") {
        Ok(t) if !t.trim().is_empty() => t.trim().to_string(),
        _ => std::process::exit(1),
    };

    let mut headers = HeaderMap::with_capacity(2);
    headers.insert(AUTHORIZATION, HeaderValue::from_str(&token)?);
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));

    let client = reqwest::Client::builder()
        .default_headers(headers)
        .pool_max_idle_per_host(32)
        .pool_idle_timeout(Some(Duration::from_secs(120)))
        .timeout(Duration::from_secs(2))
        .tcp_nodelay(true)
        .tcp_keepalive(Some(Duration::from_secs(10)))
        .build()?;

    let _ = client.get("https://discord.com/api/v9/gateway").send().await;

    let identify = format!(
        r#"{{"op":2,"d":{{"token":"{}","properties":{{"os":"linux","browser":"chrome","device":"pc"}},"presence":{{"status":"invisible","afk":false}}}}}}"#,
        token
    );

    let mut backoff_ms: u64 = 100;

    loop {
        match connect_async(GATEWAY_URL).await {
            Ok((ws_stream, _)) => {
                backoff_ms = 100;

                let mut session_id = String::with_capacity(64);
                let last_seq = Arc::new(AtomicI64::new(-1));
                let (mut write, mut read) = ws_stream.split();
                let (tx, mut rx) = mpsc::channel::<Message>(128);

                let writer_task = tokio::spawn(async move {
                    while let Some(msg) = rx.recv().await {
                        if write.send(msg).await.is_err() {
                            break;
                        }
                    }
                });

                let mut hb_task: Option<tokio::task::JoinHandle<()>> = None;

                while let Some(Ok(msg)) = read.next().await {
                    match msg {
                        Message::Text(text) => {
                            let bytes = text.as_bytes();
                            let Ok(hdr) = serde_json::from_slice::<GatewayHeader<'_>>(bytes) else {
                                continue;
                            };

                            if let Some(s) = hdr.s {
                                last_seq.store(s, Ordering::Relaxed);
                            }

                            match hdr.op {
                                10 => {
                                    let hb_ms = serde_json::from_slice::<HelloEnvelope>(bytes)
                                        .ok()
                                        .and_then(|e| e.d)
                                        .map(|h| h.heartbeat_interval)
                                        .unwrap_or(30000);

                                    if tx.send(Message::Text(identify.clone())).await.is_err() {
                                        break;
                                    }

                                    if let Some(old) = hb_task.take() {
                                        old.abort();
                                    }

                                    let tx_hb = tx.clone();
                                    let seq_hb = Arc::clone(&last_seq);
                                    hb_task = Some(tokio::spawn(async move {
                                        loop {
                                            tokio::time::sleep(Duration::from_millis(hb_ms)).await;
                                            let payload =
                                                make_hb_payload(seq_hb.load(Ordering::Relaxed));
                                            if tx_hb.send(Message::Text(payload)).await.is_err() {
                                                break;
                                            }
                                        }
                                    }));
                                }
                                1 => {
                                    let payload = make_hb_payload(last_seq.load(Ordering::Relaxed));
                                    let _ = tx.send(Message::Text(payload)).await;
                                }
                                7 | 9 => break,
                                0 => match hdr.t.as_deref() {
                                    Some("READY") => {
                                        if let Ok(ready_env) =
                                            serde_json::from_slice::<ReadyEnvelope<'_>>(bytes)
                                        {
                                            if let Some(r) = ready_env.d {
                                                session_id.clear();
                                                session_id.push_str(r.session_id.as_ref());
                                            }
                                        }
                                    }
                                    Some("MESSAGE_CREATE") => {
                                        dispatch_fast(bytes, &session_id, &client);
                                    }
                                    _ => {}
                                },
                                _ => {}
                            }
                        }
                        Message::Ping(p) => {
                            let _ = tx.send(Message::Pong(p)).await;
                        }
                        Message::Close(_) => break,
                        _ => {}
                    }
                }

                if let Some(h) = hb_task {
                    h.abort();
                }
                drop(tx);
                let _ = writer_task.await;
            }
            Err(_) => {
                backoff_ms = (backoff_ms * 2).min(2500);
            }
        }

        tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
    }
}
