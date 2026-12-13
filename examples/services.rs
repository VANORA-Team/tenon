//! Register a banner before its text formatter and follow it through a restart.

use std::sync::Arc;

use serde_json::Value;
use tenon::{BoxFuture, HostSpec, Kernel, PluginDriver, Scope, TenonError, UnitDescriptor};

struct App;

impl HostSpec for App {
    type HostContext = String;
    type Service = fn(&str) -> String;
    type Contributions = String;
}

struct Formatter;

impl PluginDriver<App> for Formatter {
    fn activate<'a>(
        &'a self,
        scope: &'a mut Scope<App>,
        _config: &'a Value,
        _title: &'a String,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move { scope.provide_service("uppercase", str::to_uppercase) })
    }
}

struct Banner;

impl PluginDriver<App> for Banner {
    fn activate<'a>(
        &'a self,
        scope: &'a mut Scope<App>,
        _config: &'a Value,
        title: &'a String,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let uppercase = scope
                .required_service(&"uppercase".into())
                .ok_or("missing uppercase service")?;
            scope.set_contributions(uppercase(title));
            Ok(())
        })
    }
}

fn show_banner(kernel: &Kernel<App>) {
    let snapshot = kernel.snapshot();
    match snapshot.active_plugins.get("banner") {
        Some(entry) => println!("{} displays {}", entry.instance, entry.contributions),
        None => println!("Banner is waiting for the formatter"),
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), TenonError> {
    let kernel = Kernel::<App>::new("Welcome".to_owned());
    let banner = UnitDescriptor::new("banner", "1.0.0").with_requires(["uppercase"]);
    let formatter = UnitDescriptor::new("formatter", "1.0.0").with_provides(["uppercase"]);
    let id = formatter.id.clone();

    kernel
        .register(banner, Arc::new(Banner), Value::Null, true)
        .await?;
    show_banner(&kernel);
    kernel
        .register(formatter, Arc::new(Formatter), Value::Null, true)
        .await?;
    show_banner(&kernel);

    kernel.disable(&id).await?;
    show_banner(&kernel);
    kernel.enable(&id).await?;
    show_banner(&kernel);
    kernel.shutdown().await;
    Ok(())
}
