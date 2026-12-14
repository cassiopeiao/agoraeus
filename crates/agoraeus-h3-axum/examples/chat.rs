use agoraeus_core::{Client, JoinError, MessageType, Room, Value, async_trait};
use agoraeus_h3_axum::H3Server;
use agoraeus_schema::{ArraySchema, Schema};

#[derive(Schema, Default)]
struct ChatState {
    messages: ArraySchema<String>,
}

struct Chat {
    state: ChatState,
}

#[async_trait]
impl Room for Chat {
    fn state(&mut self) -> &mut dyn Schema {
        &mut self.state
    }

    async fn on_join(
        &mut self,
        _client: &Client,
        _options: &Value,
        _auth: &Value,
    ) -> Result<(), JoinError> {
        self.state.messages.push("joined".into());
        Ok(())
    }

    async fn on_message(&mut self, _client: &Client, message: &MessageType, data: &Value) {
        if let MessageType::String(kind) = message {
            if kind == "chat" {
                if let Some(text) = data.get("text").and_then(Value::as_str) {
                    self.state.messages.push(text.to_string());
                }
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let server = H3Server::new()?;
    println!("fingerprint: {:?}", server.fingerprint());
    server.define("chat", || {
        Box::new(Chat {
            state: ChatState::default(),
        })
    });
    server.listen("0.0.0.0:2568".parse()?).await?;
    Ok(())
}
