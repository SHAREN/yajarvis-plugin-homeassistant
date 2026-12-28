use super::*;
use std::collections::BTreeSet;

// Unlike the general catalog, this snapshot must reject incomplete state rows.
#[derive(Deserialize)]
struct CatalogRow {
    entity_id: String,
    #[serde(rename = "state")]
    _state: String,
    #[serde(rename = "attributes")]
    _attributes: serde_json::Map<String, Value>,
}

impl Client {
    async fn assist_catalog(&self) -> Result<Vec<CatalogRow>, String> {
        let states = self.request(reqwest::Method::GET, "states", None).await?;
        serde_json::from_value(states)
            .map_err(|_| "Неверный список устройств Home Assistant".into())
    }

    pub(crate) async fn assist_visibility(&self) -> Result<Value, String> {
        let (entities, (registry, exposures)) =
            tokio::try_join!(self.assist_catalog(), ws::assist_snapshot(&self.cfg))?;
        visibility(&self.cfg, &entities, &registry, &exposures)
    }
}

fn visibility(
    cfg: &Config,
    entities: &[CatalogRow],
    registry: &Value,
    exposures: &Value,
) -> Result<Value, String> {
    let invalid = || "Неполный или неверный ответ Home Assistant".to_string();
    if entities.is_empty() {
        return Err(invalid());
    }
    let mut ids = BTreeSet::new();
    for entity in entities {
        if !valid_entity(&entity.entity_id) || !ids.insert(entity.entity_id.as_str()) {
            return Err(invalid());
        }
    }
    let mut hidden = BTreeSet::new();
    let mut registered = BTreeSet::new();
    for row in registry.as_array().ok_or_else(invalid)? {
        let id = row.get("entity_id").and_then(Value::as_str).filter(|id| valid_entity(id))
            .ok_or_else(invalid)?;
        if !registered.insert(id) {
            return Err(invalid());
        }
        for field in ["hidden_by", "disabled_by"] {
            match row.get(field) {
                Some(Value::Null) => {}
                Some(Value::String(_)) => { hidden.insert(id); }
                _ => return Err(invalid()),
            }
        }
    }
    let exposure_map = exposures.as_object().ok_or_else(invalid)?;
    let mut exposed = 0usize;
    for (id, assistants) in exposure_map {
        let assistants = assistants.as_object().ok_or_else(invalid)?;
        if !valid_entity(id) || assistants.values().any(|v| !v.is_boolean()) {
            return Err(invalid());
        }
        if assistants.get("conversation").and_then(Value::as_bool) == Some(true) {
            exposed += 1;
        }
    }
    let mut show = Vec::new();
    let mut hide = Vec::new();
    for id in ids {
        let domain = id.split_once('.').unwrap().0;
        if hidden.contains(id) || cfg.exclude_domains.iter().any(|d| d == domain) {
            continue;
        }
        let assist = exposure_map.get(id)
            .and_then(|v| v.get("conversation"))
            .and_then(Value::as_bool) == Some(true);
        let excluded = cfg.exclude_entities.iter().any(|e| e == id);
        match (assist, excluded) {
            (true, true) => show.push(id),
            (false, false) => hide.push(id),
            _ => {}
        }
    }
    Ok(json!({"show": show, "hide": hide, "exposed": exposed}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Json, Router,
        extract::{State, ws::{Message, WebSocket, WebSocketUpgrade}},
        routing::get,
    };

    #[derive(Clone)]
    struct Fixture {
        states: Value,
        registry: Value,
        exposures: Value,
        deny: bool,
        commands: Arc<Mutex<Vec<String>>>,
    }

    async fn receive(ws: &mut WebSocket) -> Option<Value> {
        let Some(Ok(Message::Text(text))) = ws.recv().await else {
            return None;
        };
        serde_json::from_str(&text).ok()
    }

    async fn reply(ws: &mut WebSocket, value: Value) -> bool {
        ws.send(Message::Text(value.to_string().into())).await.is_ok()
    }

    async fn socket(
        upgrade: WebSocketUpgrade,
        State(fixture): State<Arc<Mutex<Fixture>>>,
    ) -> axum::response::Response {
        upgrade.on_upgrade(move |mut ws| async move {
            if !reply(&mut ws, json!({"type": "auth_required"})).await { return; }
            let Some(auth) = receive(&mut ws).await else { return; };
            assert_eq!(auth["access_token"], "test-token");
            if !reply(&mut ws, json!({"type": "auth_ok"})).await { return; }
            for expected in ["config/entity_registry/list", "homeassistant/expose_entity/list"] {
                let Some(request) = receive(&mut ws).await else { return; };
                assert_eq!(request["type"], expected);
                let response = {
                    let fixture = fixture.lock().unwrap();
                    fixture.commands.lock().unwrap().push(expected.into());
                    let denied = fixture.deny && expected == "homeassistant/expose_entity/list";
                    let result = if expected == "config/entity_registry/list" {
                        fixture.registry.clone()
                    } else {
                        json!({"exposed_entities": fixture.exposures})
                    };
                    json!({"id": request["id"], "type": "result", "success": !denied, "result": result})
                };
                if !reply(&mut ws, response).await { return; }
            }
        })
    }

    #[tokio::test]
    async fn assist_visibility_uses_fresh_read_only_lists_and_rejects_bad_data() {
        let states = [
            "light.visible", "light.hidden", "scene.evening", "switch.hidden_ha",
            "switch.disabled_ha", "sensor.blocked", "switch.already_hidden", "switch.other",
        ].map(|id| json!({"entity_id": id, "state": "on", "attributes": {}}));
        let registry: Vec<Value> = states.iter().map(|state| {
            let id = state["entity_id"].as_str().unwrap();
            json!({
                "entity_id": id,
                "hidden_by": if id == "switch.hidden_ha" { json!("user") } else { Value::Null },
                "disabled_by": if id == "switch.disabled_ha" { json!("user") } else { Value::Null },
            })
        }).collect();
        let fixture = Arc::new(Mutex::new(Fixture {
            states: json!(states),
            registry: json!(registry),
            exposures: json!({
                "light.visible": {"conversation": false, "google_assistant": true},
                "light.hidden": {"conversation": true},
                "scene.evening": {"conversation": true},
                "switch.hidden_ha": {"conversation": true},
                "switch.disabled_ha": {"conversation": true},
                "sensor.blocked": {"conversation": true},
                "light.absent": {"conversation": true}
            }),
            deny: false,
            commands: Arc::default(),
        }));
        let app = Router::new()
            .route("/api/states", get(|State(f): State<Arc<Mutex<Fixture>>>| async move {
                Json(f.lock().unwrap().states.clone())
            }))
            .route("/api/websocket", get(socket))
            .with_state(fixture.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let ha = HomeAssistant::new().unwrap();
        let config = json!({
            "url": url, "token": "test-token",
            "exclude_domains": ["sensor"],
            "exclude_entities": ["light.hidden", "switch.already_hidden", "switch.hidden_ha"]
        });
        let request = || json!({"op": "assist.visibility", "config": config});
        assert_eq!(ha.request(request()).await.unwrap(), json!({
            "show": ["light.hidden"], "hide": ["light.visible", "switch.other"], "exposed": 6
        }));
        assert_eq!(*fixture.lock().unwrap().commands.lock().unwrap(),
            ["config/entity_registry/list", "homeassistant/expose_entity/list"]);

        fixture.lock().unwrap().exposures = json!({});
        assert_eq!(ha.request(request()).await.unwrap(), json!({
            "show": [], "hide": ["light.visible", "scene.evening", "switch.other"], "exposed": 0
        }));
        fixture.lock().unwrap().deny = true;
        assert!(ha.request(request()).await.is_err());
        fixture.lock().unwrap().deny = false;
        fixture.lock().unwrap().exposures = json!({"light.visible": {"conversation": "true"}});
        assert!(ha.request(request()).await.is_err());
        fixture.lock().unwrap().exposures = Value::Null;
        assert!(ha.request(request()).await.is_err());
        fixture.lock().unwrap().registry = json!([{"entity_id": "light.visible"}]);
        assert!(ha.request(request()).await.is_err());
        fixture.lock().unwrap().registry = json!(registry);
        fixture.lock().unwrap().exposures = json!({});
        fixture.lock().unwrap().states = json!([{"state": "on"}]);
        assert!(ha.request(request()).await.is_err());
        fixture.lock().unwrap().states = json!([{"entity_id": "light.visible"}]);
        assert!(ha.request(request()).await.is_err());
        let mut with_args = request();
        with_args["args"] = json!({"unexpected": true});
        assert!(ha.request(with_args).await.is_err());
        server.abort();
    }
}
