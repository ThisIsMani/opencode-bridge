use crate::config::{ModelSelection, OpenCodeConfig, OpenCodeConnection};
use crate::engine::{Engine, StreamSink, StreamSnapshot};
use crate::types::{other, AppResult};
use futures_util::StreamExt;
use reqwest::Client;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use tokio::process::{Child, Command};
use tokio::sync::Mutex;
use tokio::time::{sleep, timeout, Instant};

const STREAM_TIMEOUT: Duration = Duration::from_secs(10 * 60);

pub struct OpenCode {
    child: Option<Mutex<Child>>,
    base_url: String,
    http: Client,
    agent: Option<String>,
    model: Option<ModelSelection>,
}

#[derive(Deserialize)]
struct SessionResponse {
    id: String,
}

#[derive(Deserialize)]
struct PromptResponse {
    parts: Vec<PromptPart>,
}

#[derive(Deserialize)]
#[serde(tag = "type")]
enum PromptPart {
    #[serde(rename = "text")]
    Text { text: String },
    #[serde(other)]
    Other,
}

enum InputKind {
    Prompt { message: String },
    Command { command: String, arguments: String },
}

#[derive(Default)]
struct StreamAccumulator {
    status: String,
    reasoning: String,
    output: String,
    part_types: Map<String, Value>,
}

#[derive(Deserialize)]
struct ServerEvent {
    #[serde(rename = "type")]
    kind: String,
    properties: Value,
}

impl OpenCode {
    pub async fn connect(config: &OpenCodeConfig) -> AppResult<Self> {
        let http = Client::builder().timeout(Duration::from_secs(120)).build()?;
        let agent = config.agent.clone();
        let model = config.model.clone();

        match &config.connection {
            OpenCodeConnection::External { base_url } => {
                let opencode = Self {
                    child: None,
                    base_url: base_url.clone(),
                    http,
                    agent,
                    model,
                };
                opencode.wait_until_ready().await?;
                Ok(opencode)
            }
            OpenCodeConnection::Managed {
                bin,
                hostname,
                port,
            } => {
                let base_url = format!("http://{hostname}:{port}");
                let child = Command::new(bin)
                    .args(["serve", "--hostname", hostname, "--port", &port.to_string()])
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .spawn()
                    .map_err(|error| other(format!("failed to start `opencode serve`: {error}")))?;

                let opencode = Self {
                    child: Some(Mutex::new(child)),
                    base_url,
                    http,
                    agent,
                    model,
                };
                opencode.wait_until_ready().await?;
                Ok(opencode)
            }
        }
    }

    async fn create_session_inner(&self) -> AppResult<String> {
        let response = self
            .http
            .post(format!("{}/session", self.base_url))
            .json(&json!({}))
            .send()
            .await?;

        let response = response.error_for_status()?;
        let session: SessionResponse = response.json().await?;
        Ok(session.id)
    }

    async fn send_inner(&self, session_id: &str, input: &str) -> AppResult<String> {
        match parse_input_kind(input) {
            InputKind::Prompt { message } => self.send_prompt(session_id, &message).await,
            InputKind::Command { command, arguments } => {
                self.send_command(session_id, &command, &arguments).await
            }
        }
    }

    async fn shutdown_inner(&self) -> AppResult<()> {
        if let Some(child) = &self.child {
            let mut child = child.lock().await;
            if child.try_wait()?.is_none() {
                child.kill().await?;
                let _ = child.wait().await?;
            }
        }

        Ok(())
    }

    async fn stream_inner(
        &self,
        session_id: &str,
        input: &str,
        sink: Arc<dyn StreamSink>,
    ) -> AppResult<String> {
        let response = self
            .http
            .get(format!("{}/event", self.base_url))
            .timeout(STREAM_TIMEOUT)
            .send()
            .await
            .map_err(|error| other(format!("stream setup failed: {error}")))?
            .error_for_status()
            .map_err(|error| other(format!("stream setup failed: {error}")))?;

        let session_id_owned = session_id.to_string();
        let listener = tokio::spawn(async move {
            Self::consume_event_stream(response, session_id_owned, sink).await
        });

        let send_result = self.send_inner(session_id, input).await;
        if send_result.is_err() {
            listener.abort();
            return send_result;
        }

        let listener_result = timeout(STREAM_TIMEOUT, listener)
            .await
            .map_err(|_| other("timed out waiting for streaming events"))?;
        let listener_result = listener_result
            .map_err(|error| other(format!("stream listener task failed: {error}")))?;
        listener_result?;

        send_result
    }

    async fn send_prompt(&self, session_id: &str, message: &str) -> AppResult<String> {
        let mut payload = Map::new();
        payload.insert(
            "parts".to_string(),
            json!([{ "type": "text", "text": message }]),
        );

        if let Some(agent) = &self.agent {
            payload.insert("agent".to_string(), Value::String(agent.clone()));
        }

        if let Some(model) = &self.model {
            payload.insert(
                "model".to_string(),
                json!({
                    "providerID": model.provider_id,
                    "modelID": model.model_id,
                }),
            );
        }

        let response = self
            .http
            .post(format!("{}/session/{session_id}/message", self.base_url))
            .json(&Value::Object(payload))
            .send()
            .await?
            .error_for_status()?;

        Self::extract_text(response.json::<PromptResponse>().await?)
    }

    async fn send_command(&self, session_id: &str, command: &str, arguments: &str) -> AppResult<String> {
        let mut payload = Map::new();
        payload.insert("command".to_string(), Value::String(command.to_string()));
        payload.insert(
            "arguments".to_string(),
            Value::String(arguments.to_string()),
        );

        if let Some(agent) = &self.agent {
            payload.insert("agent".to_string(), Value::String(agent.clone()));
        }

        if let Some(model) = &self.model {
            payload.insert(
                "model".to_string(),
                Value::String(format!("{}/{}", model.provider_id, model.model_id)),
            );
        }

        let response = self
            .http
            .post(format!("{}/session/{session_id}/command", self.base_url))
            .json(&Value::Object(payload))
            .send()
            .await?
            .error_for_status()?;

        Self::extract_text(response.json::<PromptResponse>().await?)
    }

    fn extract_text(response: PromptResponse) -> AppResult<String> {
        let text = response
            .parts
            .into_iter()
            .filter_map(|part| match part {
                PromptPart::Text { text } => Some(text),
                PromptPart::Other => None,
            })
            .collect::<Vec<_>>()
            .join("\n\n");

        let text = text.trim().to_string();
        if text.is_empty() {
            return Err(other("opencode returned no assistant text").into());
        }

        Ok(text)
    }

    async fn consume_event_stream(
        response: reqwest::Response,
        session_id: String,
        sink: Arc<dyn StreamSink>,
    ) -> AppResult<()> {
        let mut accumulator = StreamAccumulator {
            status: "Working...".to_string(),
            ..StreamAccumulator::default()
        };
        let mut buffer = String::new();
        let mut stream = response.bytes_stream();

        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            buffer.push_str(&String::from_utf8_lossy(&chunk));

            while let Some(index) = buffer.find("\n\n") {
                let frame = buffer[..index].replace('\r', "");
                buffer.drain(..index + 2);

                let Some(data) = extract_sse_data(&frame) else {
                    continue;
                };

                let event: ServerEvent = match serde_json::from_str(&data) {
                    Ok(event) => event,
                    Err(_) => continue,
                };

                if Self::apply_event(&mut accumulator, &session_id, event)? {
                    sink.update(StreamSnapshot {
                        status: accumulator.status.clone(),
                        reasoning: accumulator.reasoning.clone(),
                        output: accumulator.output.clone(),
                        done: true,
                    })
                    .await?;
                    return Ok(());
                }

                sink.update(StreamSnapshot {
                    status: accumulator.status.clone(),
                    reasoning: accumulator.reasoning.clone(),
                    output: accumulator.output.clone(),
                    done: false,
                })
                .await?;
            }
        }

        Err(other("stream ended before session completed").into())
    }

    fn apply_event(
        accumulator: &mut StreamAccumulator,
        session_id: &str,
        event: ServerEvent,
    ) -> AppResult<bool> {
        match event.kind.as_str() {
            "server.connected" | "server.heartbeat" => Ok(false),
            "message.part.updated" => {
                let Some(part) = event.properties.get("part") else {
                    return Ok(false);
                };
                if part.get("sessionID").and_then(Value::as_str) != Some(session_id) {
                    return Ok(false);
                }

                if let Some(part_id) = part.get("id").and_then(Value::as_str) {
                    accumulator.part_types.insert(
                        part_id.to_string(),
                        part.get("type").cloned().unwrap_or(Value::Null),
                    );
                }

                match part.get("type").and_then(Value::as_str) {
                    Some("reasoning") => {
                        accumulator.reasoning = part
                            .get("text")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string();
                    }
                    Some("text") => {
                        accumulator.output = part
                            .get("text")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string();
                    }
                    Some("tool") => {
                        accumulator.status = render_tool_status(part);
                    }
                    Some("step-start") => {
                        accumulator.status = "Working...".to_string();
                    }
                    Some("step-finish") => {
                        accumulator.status = "Finalizing...".to_string();
                    }
                    _ => {}
                }

                Ok(false)
            }
            "message.part.delta" => {
                if event.properties.get("sessionID").and_then(Value::as_str) != Some(session_id) {
                    return Ok(false);
                }
                if event.properties.get("field").and_then(Value::as_str) != Some("text") {
                    return Ok(false);
                }

                let delta = event
                    .properties
                    .get("delta")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let part_id = event
                    .properties
                    .get("partID")
                    .and_then(Value::as_str)
                    .unwrap_or_default();

                match accumulator
                    .part_types
                    .get(part_id)
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                {
                    "reasoning" => accumulator.reasoning.push_str(delta),
                    "text" => accumulator.output.push_str(delta),
                    _ => {}
                }

                Ok(false)
            }
            "session.status" => {
                if event.properties.get("sessionID").and_then(Value::as_str) != Some(session_id) {
                    return Ok(false);
                }
                let status = event
                    .properties
                    .get("status")
                    .and_then(|status| status.get("type"))
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                match status {
                    "busy" => accumulator.status = "Working...".to_string(),
                    "retry" => {
                        let attempt = event
                            .properties
                            .get("status")
                            .and_then(|status| status.get("attempt"))
                            .and_then(Value::as_i64)
                            .unwrap_or_default();
                        accumulator.status = format!("Retrying (attempt {attempt})...");
                    }
                    "idle" => {
                        if accumulator.status.is_empty() {
                            accumulator.status = "Completed".to_string();
                        }
                        return Ok(true);
                    }
                    _ => {}
                }
                Ok(false)
            }
            "session.error" => {
                if event
                    .properties
                    .get("sessionID")
                    .and_then(Value::as_str)
                    .is_some_and(|value| value != session_id)
                {
                    return Ok(false);
                }

                let error = event
                    .properties
                    .get("error")
                    .and_then(|error| error.get("data"))
                    .and_then(|data| data.get("message"))
                    .and_then(Value::as_str)
                    .or_else(|| {
                        event.properties
                            .get("error")
                            .and_then(|error| error.get("name"))
                            .and_then(Value::as_str)
                    })
                    .unwrap_or("Unknown session error");
                accumulator.status = format!("Error: {error}");
                Err(other(error).into())
            }
            _ => Ok(false),
        }
    }

    async fn wait_until_ready(&self) -> AppResult<()> {
        let deadline = Instant::now() + Duration::from_secs(30);
        let health_url = format!("{}/global/health", self.base_url);

        loop {
            if let Ok(response) = self.http.get(&health_url).send().await
                && response.status().is_success()
            {
                return Ok(());
            }

            if let Some(child) = &self.child {
                let mut child = child.lock().await;
                if let Some(status) = child.try_wait()? {
                    return Err(other(format!(
                        "`opencode serve` exited before becoming ready with status {status}"
                    ))
                    .into());
                }
            }

            if Instant::now() >= deadline {
                return Err(other("timed out waiting for opencode to become ready").into());
            }

            sleep(Duration::from_millis(200)).await;
        }
    }
}

#[async_trait::async_trait]
impl Engine for OpenCode {
    async fn create_session(&self) -> AppResult<String> {
        self.create_session_inner().await
    }

    async fn send(&self, session_id: &str, input: &str) -> AppResult<String> {
        self.send_inner(session_id, input).await
    }

    async fn stream(
        &self,
        session_id: &str,
        input: &str,
        sink: Arc<dyn StreamSink>,
    ) -> AppResult<String> {
        self.stream_inner(session_id, input, sink).await
    }

    async fn shutdown(&self) -> AppResult<()> {
        self.shutdown_inner().await
    }
}

fn parse_input_kind(input: &str) -> InputKind {
    let trimmed = input.trim();
    if let Some(command_body) = trimmed.strip_prefix('/') {
        let command_body = command_body.trim();
        if !command_body.is_empty() {
            let mut parts = command_body.splitn(2, char::is_whitespace);
            let command = parts.next().unwrap_or_default().to_string();
            if !command.is_empty() {
                let arguments = parts.next().unwrap_or_default().trim().to_string();
                return InputKind::Command { command, arguments };
            }
        }
    }

    InputKind::Prompt {
        message: input.to_string(),
    }
}

fn extract_sse_data(frame: &str) -> Option<String> {
    let data = frame
        .lines()
        .filter_map(|line| line.strip_prefix("data:"))
        .map(str::trim_start)
        .collect::<Vec<_>>()
        .join("\n");

    if data.is_empty() {
        None
    } else {
        Some(data)
    }
}

fn render_tool_status(part: &Value) -> String {
    let tool = part.get("tool").and_then(Value::as_str).unwrap_or("tool");
    let state = part.get("state").unwrap_or(&Value::Null);
    let status = state.get("status").and_then(Value::as_str).unwrap_or("running");

    match status {
        "running" => {
            let title = state.get("title").and_then(Value::as_str).unwrap_or(tool);
            format!("Running {title}...")
        }
        "completed" => {
            let title = state.get("title").and_then(Value::as_str).unwrap_or(tool);
            format!("Completed {title}")
        }
        "error" => {
            let error = state.get("error").and_then(Value::as_str).unwrap_or("tool failed");
            format!("Tool error: {error}")
        }
        _ => format!("Waiting on {tool}..."),
    }
}
