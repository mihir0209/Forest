use std::{collections::HashMap, ffi::OsString, future::Future};

tokio::task_local! {
    static OVERRIDES: HashMap<String, Option<OsString>>;
}

pub(crate) fn var(key: &str) -> Result<String, std::env::VarError> {
    if let Ok(Some(value)) = OVERRIDES.try_with(|values| values.get(key).cloned()) {
        return value
            .ok_or(std::env::VarError::NotPresent)?
            .into_string()
            .map_err(std::env::VarError::NotUnicode);
    }
    std::env::var(key)
}

fn values(entries: &[(&str, Option<OsString>)]) -> HashMap<String, Option<OsString>> {
    entries
        .iter()
        .map(|(key, value)| ((*key).to_owned(), value.clone()))
        .collect()
}

pub(crate) async fn scope<T>(
    entries: &[(&str, Option<OsString>)],
    future: impl Future<Output = T>,
) -> T {
    OVERRIDES.scope(values(entries), future).await
}

pub(crate) fn sync_scope<T>(entries: &[(&str, Option<OsString>)], run: impl FnOnce() -> T) -> T {
    OVERRIDES.sync_scope(values(entries), run)
}

pub(crate) fn admin_token(key: &str, token: &str) -> Vec<(&'static str, Option<OsString>)> {
    [
        "ADMIN_API_TOKEN",
        "ADMIN_KEY",
        "ROUTER_API_KEY",
        "NINEROUTER_API_KEY",
        "NINE_ROUTER_API_KEY",
        "INTERNAL_API_TOKEN",
    ]
    .into_iter()
    .map(|name| (name, (name == key).then(|| token.into())))
    .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scoped_values_are_parallel_and_restore_after_await_and_panic() {
    let before = std::env::var("ADMIN_API_TOKEN");
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
    let mut tasks = Vec::new();
    for token in ["first-local-token", "second-local-token"] {
        let barrier = barrier.clone();
        tasks.push(tokio::spawn(async move {
            scope(&admin_token("ADMIN_API_TOKEN", token), async {
                barrier.wait().await;
                tokio::task::yield_now().await;
                assert_eq!(crate::auth::resolve_configured_admin_token(), token);
                assert!(
                    std::panic::catch_unwind(|| {
                        sync_scope(&admin_token("ADMIN_API_TOKEN", "nested"), || {
                            panic!("restore scope")
                        })
                    })
                    .is_err()
                );
                assert_eq!(crate::auth::resolve_configured_admin_token(), token);
            })
            .await;
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    assert_eq!(var("ADMIN_API_TOKEN"), before);
    assert_eq!(std::env::var("ADMIN_API_TOKEN"), before);
}
