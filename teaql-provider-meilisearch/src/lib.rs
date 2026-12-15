use teaql_core::{EntityDescriptor, GeneratedValues, Record, Value};
use teaql_data_service::{
    DataServiceCapabilities, DataServiceExecutor, DataServiceOperation, ExecutionMetadata,
    MutationExecutor, MutationRequest, MutationResult, QueryExecutor, QueryRequest, QueryResult,
};

#[derive(Debug)]
pub struct MeilisearchError(pub String);

impl std::fmt::Display for MeilisearchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Meilisearch Error: {}", self.0)
    }
}

impl std::error::Error for MeilisearchError {}

#[derive(Clone)]
pub struct MeilisearchProvider {
    client: reqwest::Client,
    host: String,
    api_key: Option<String>,
}

impl MeilisearchProvider {
    pub fn new(host: impl Into<String>, api_key: Option<String>) -> Self {
        Self {
            client: reqwest::Client::new(),
            host: host.into(),
            api_key,
        }
    }

    fn request_builder(&self, method: reqwest::Method, url: &str) -> reqwest::RequestBuilder {
        let mut builder = self.client.request(method, url);
        if let Some(key) = &self.api_key {
            builder = builder.header("Authorization", format!("Bearer {}", key));
        }
        builder
    }

    pub async fn sync_schema(
        &self,
        _descriptor: &EntityDescriptor,
    ) -> Result<(), MeilisearchError> {
        Ok(())
    }
}

impl DataServiceExecutor for MeilisearchProvider {
    type Error = MeilisearchError;

    fn capabilities(&self) -> DataServiceCapabilities {
        DataServiceCapabilities::default()
    }
}

fn json_to_value(json: serde_json::Value) -> Value {
    match json {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Bool(b),
        serde_json::Value::Number(n) => n
            .as_i64()
            .map(Value::I64)
            .or_else(|| n.as_f64().map(Value::F64))
            .unwrap_or(Value::Null),
        serde_json::Value::String(s) => Value::Text(s),
        serde_json::Value::Array(arr) => Value::List(arr.into_iter().map(json_to_value).collect()),
        serde_json::Value::Object(map) => {
            let mut record = Record::new();
            for (k, v) in map {
                record.insert(k, json_to_value(v));
            }
            Value::Object(record)
        }
    }
}

impl QueryExecutor for MeilisearchProvider {
    async fn query(&self, request: QueryRequest) -> Result<QueryResult, Self::Error> {
        let started_at = std::time::SystemTime::now();
        let entity = request.query.entity.clone();
        let search = request.query.search_with_text.clone().unwrap_or_default();

        let url = format!("{}/indexes/{}/search", self.host, entity);
        let payload = serde_json::json!({
            "q": search,
            "limit": 100
        });

        let res = self
            .request_builder(reqwest::Method::POST, &url)
            .json(&payload)
            .send()
            .await
            .map_err(|_| MeilisearchError("Search request failed (transport)".to_owned()))?;

        if !res.status().is_success() {
            return Err(MeilisearchError(format!(
                "Search failed: HTTP {}",
                res.status().as_u16()
            )));
        }

        let json: serde_json::Value = res
            .json()
            .await
            .map_err(|_| MeilisearchError("Search response was not valid JSON".to_owned()))?;

        let mut rows = Vec::new();
        if let Some(hits) = json.get("hits").and_then(|h| h.as_array()) {
            for hit in hits {
                if let serde_json::Value::Object(map) = hit {
                    let mut record = Record::new();
                    for (k, v) in map {
                        record.insert(k.clone(), json_to_value(v.clone()));
                    }
                    rows.push(teaql_core::CompactRow::from_map(record));
                }
            }
        }

        Ok(QueryResult {
            rows,
            metadata: ExecutionMetadata {
                statements: Vec::new(),
                sql_log: Default::default(),
                debug_query: Some("Meilisearch search request (payload omitted)".to_owned()),
                backend: "meilisearch".to_owned(),
                operation: DataServiceOperation::Query,
                started_at,
                ended_at: std::time::SystemTime::now(),
                affected_rows: None,
                result_count: Some(
                    json.get("hits")
                        .and_then(|h| h.as_array())
                        .map(|a| a.len())
                        .unwrap_or(0),
                ),
                trace_chain: Vec::new(),
                comment: None,
                backend_request_id: None,
                parameterized_query: None,
                params: Vec::new(),
            },
        })
    }
}

impl MutationExecutor for MeilisearchProvider {
    async fn mutate(&self, request: MutationRequest) -> Result<MutationResult, Self::Error> {
        let started_at = std::time::SystemTime::now();

        match request.command {
            teaql_data_service::MutationCommand::Insert(cmd) => {
                let entity = cmd.entity.clone();
                let url = format!("{}/indexes/{}/documents?primaryKey=id", self.host, entity);

                let mut map = serde_json::Map::new();
                for (k, v) in &cmd.values {
                    map.insert(k.clone(), v.to_json_value());
                }
                let payload = serde_json::Value::Array(vec![serde_json::Value::Object(map)]);

                let res = self
                    .request_builder(reqwest::Method::POST, &url)
                    .json(&payload)
                    .send()
                    .await
                    .map_err(|_| {
                        MeilisearchError("Insert request failed (transport)".to_owned())
                    })?;

                if !res.status().is_success() {
                    return Err(MeilisearchError(format!(
                        "Insert failed: HTTP {}",
                        res.status().as_u16()
                    )));
                }

                Ok(MutationResult {
                    affected_rows: 1,
                    generated_values: GeneratedValues::new(),
                    persisted_snapshot: None,
                    metadata: ExecutionMetadata {
                        statements: Vec::new(),
                        sql_log: Default::default(),
                        debug_query: Some(format!("POST {} to Meilisearch", entity)),
                        backend: "meilisearch".to_owned(),
                        operation: DataServiceOperation::Update,
                        started_at,
                        ended_at: std::time::SystemTime::now(),
                        affected_rows: Some(1),
                        result_count: None,
                        trace_chain: Vec::new(),
                        comment: None,
                        backend_request_id: None,
                        parameterized_query: None,
                        params: Vec::new(),
                    },
                })
            }
            _ => {
                // Ignore other mutations or return an error depending on strictness
                Ok(MutationResult {
                    affected_rows: 0,
                    generated_values: GeneratedValues::new(),
                    persisted_snapshot: None,
                    metadata: ExecutionMetadata {
                        statements: Vec::new(),
                        sql_log: Default::default(),
                        debug_query: Some("Skipped non-insert mutation".to_owned()),
                        backend: "meilisearch".to_owned(),
                        operation: DataServiceOperation::Update,
                        started_at,
                        ended_at: std::time::SystemTime::now(),
                        affected_rows: Some(0),
                        result_count: None,
                        trace_chain: Vec::new(),
                        comment: None,
                        backend_request_id: None,
                        parameterized_query: None,
                        params: Vec::new(),
                    },
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;

    const QUERY_CANARY: &str = "query-secret-canary-7c87";
    const INSERT_CANARY: &str = "document-secret-canary-1b54";

    fn serve_once(
        status: u16,
        response_body: &'static str,
    ) -> (String, std::thread::JoinHandle<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let handle = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(std::time::Duration::from_secs(5)))
                .unwrap();
            let mut request = Vec::new();
            let mut expected_len = None;
            loop {
                let mut chunk = [0_u8; 4096];
                let count = stream.read(&mut chunk).unwrap();
                if count == 0 {
                    break;
                }
                request.extend_from_slice(&chunk[..count]);
                if let Some(header_end) = request.windows(4).position(|bytes| bytes == b"\r\n\r\n")
                {
                    let body_start = header_end + 4;
                    let body_len = *expected_len.get_or_insert_with(|| {
                        String::from_utf8_lossy(&request[..header_end])
                            .lines()
                            .find_map(|line| {
                                line.to_ascii_lowercase()
                                    .strip_prefix("content-length: ")
                                    .and_then(|len| len.parse::<usize>().ok())
                            })
                            .unwrap_or(0)
                    });
                    if request.len() >= body_start + body_len {
                        break;
                    }
                }
            }
            let response = format!(
                "HTTP/1.1 {status} Test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response_body}",
                response_body.len()
            );
            stream.write_all(response.as_bytes()).unwrap();
            String::from_utf8(request).unwrap()
        });
        (url, handle)
    }

    fn query_request() -> QueryRequest {
        QueryRequest {
            query: teaql_core::SelectQuery::new("customer").search_with_text(QUERY_CANARY),
            trace_chain: Vec::new(),
            intent: teaql_core::QueryIntent::new(
                "verify bounded provider query",
                "verify provider query behavior",
            )
            .unwrap(),
            capture_debug_query: true,
            capture_execution_metadata: true,
        }
    }

    #[test]
    fn meilisearch_payload_does_not_escape_to_process_output() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::meilisearch_payload_canary_child",
                "--nocapture",
            ])
            .env("TEAQL_MEILI_CANARY_CHILD", "1")
            .output()
            .unwrap();
        assert!(output.status.success());
        assert!(String::from_utf8_lossy(&output.stdout).contains("running 1 test"));
        for output_bytes in [&output.stdout, &output.stderr] {
            let rendered = String::from_utf8_lossy(output_bytes);
            assert!(!rendered.contains(QUERY_CANARY));
            assert!(!rendered.contains(INSERT_CANARY));
        }
    }

    #[tokio::test]
    async fn meilisearch_payload_canary_child() {
        if std::env::var_os("TEAQL_MEILI_CANARY_CHILD").is_none() {
            return;
        }

        let (url, request) = serve_once(200, r#"{"hits":[]}"#);
        let result = MeilisearchProvider::new(url, None)
            .query(query_request())
            .await
            .unwrap();
        assert!(request.join().unwrap().contains(QUERY_CANARY));
        assert!(!result.metadata.debug_query.unwrap().contains(QUERY_CANARY));

        let (url, request) = serve_once(200, r#"{"taskUid":1}"#);
        let result = MeilisearchProvider::new(url, None)
            .mutate(
                teaql_data_service::MutationCommand::Insert(
                    teaql_core::InsertCommand::new("customer")
                        .value("password_hash", INSERT_CANARY),
                )
                .request("audited provider conformance test")
                .unwrap(),
            )
            .await
            .unwrap();
        assert!(request.join().unwrap().contains(INSERT_CANARY));
        assert!(!result.metadata.debug_query.unwrap().contains(INSERT_CANARY));

        let (url, request) = serve_once(400, r#"{"error":"query-secret-canary-7c87"}"#);
        let error = MeilisearchProvider::new(url, None)
            .query(query_request())
            .await
            .unwrap_err();
        assert!(request.join().unwrap().contains(QUERY_CANARY));
        assert!(!error.to_string().contains(QUERY_CANARY));

        let (url, request) = serve_once(400, r#"{"error":"document-secret-canary-1b54"}"#);
        let error = MeilisearchProvider::new(url, None)
            .mutate(
                teaql_data_service::MutationCommand::Insert(
                    teaql_core::InsertCommand::new("customer")
                        .value("password_hash", INSERT_CANARY),
                )
                .request("audited provider conformance test")
                .unwrap(),
            )
            .await
            .unwrap_err();
        assert!(request.join().unwrap().contains(INSERT_CANARY));
        assert!(!error.to_string().contains(INSERT_CANARY));
    }

    #[test]
    fn test_recursive_json_to_value_conversion_for_meilisearch() {
        let json = serde_json::json!({
            "null_val": null,
            "bool_val": true,
            "int_val": 42,
            "float_val": 1.23,
            "str_val": "hello",
            "arr_val": [1, "two", null],
            "obj_val": {
                "nested": "value"
            }
        });

        let val = json_to_value(json);
        match val {
            Value::Object(record) => {
                assert_eq!(record.get("null_val"), Some(&Value::Null));
                assert_eq!(record.get("bool_val"), Some(&Value::Bool(true)));
                assert_eq!(record.get("int_val"), Some(&Value::I64(42)));
                assert_eq!(record.get("float_val"), Some(&Value::F64(1.23)));
                assert_eq!(
                    record.get("str_val"),
                    Some(&Value::Text("hello".to_string()))
                );

                let arr = record.get("arr_val").unwrap();
                match arr {
                    Value::List(list) => {
                        assert_eq!(list.len(), 3);
                        assert_eq!(list[0], Value::I64(1));
                        assert_eq!(list[1], Value::Text("two".to_string()));
                        assert_eq!(list[2], Value::Null);
                    }
                    _ => {
                        panic!("Expected List");
                    }
                }

                let obj = record.get("obj_val").unwrap();
                match obj {
                    Value::Object(nested) => {
                        assert_eq!(
                            nested.get("nested"),
                            Some(&Value::Text("value".to_string()))
                        );
                    }
                    _ => {
                        panic!("Expected Object");
                    }
                }
            }
            _ => panic!("Expected Object"),
        }
    }
}
