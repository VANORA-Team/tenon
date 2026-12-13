# Tenon

Tenon manages plugins that provide services to each other in a Rust application.
It starts providers before their consumers. Disabling a provider suspends its
consumers first. Enabling it again restarts the plugins whose dependencies are
now available.

## Try the service example

Run this command from the repository with stable Rust.

```sh
cargo run --locked --example services
```

The [example](examples/services.rs) registers a banner before its formatter.
The banner waits until the formatter provides the `uppercase` service, then
displays `WELCOME`. Watch the instance ID change from `banner@1` to `banner@2`
when the example disables and re-enables the formatter.

## Add Tenon to an application

Choose a tag from [GitHub Releases](https://github.com/VANORA-Team/tenon/releases)
and match the Cargo version to it. For example, once `v0.1.0` is available,
add this dependency to `Cargo.toml`.

```toml
[dependencies]
tenon = { git = "https://github.com/VANORA-Team/tenon.git", tag = "v0.1.0", version = "=0.1.0" }
```

Cargo builds the tagged source with your application. Commit the application's
`Cargo.lock` to pin the resolved Git revision.

1. Implement `HostSpec` to define the context, service handles and contributions
   shared by your plugins. Pass the context to `Kernel::new`.
2. Implement `PluginDriver::activate` for each plugin. Use its `Scope` to look up
   dependencies, provide services and register cleanup with `on_dispose`.
   If activation fails, Tenon discards pending contributions and runs cleanup
   hooks in reverse order.
3. Declare services with `UnitDescriptor::with_provides` and `with_requires`.
   Use `Kernel::register` for one plugin or `Kernel::sync_units` to replace the
   full catalog.
4. Read active instances and services through `Kernel::snapshot`, or subscribe
   to changes with `Kernel::subscribe`. Await `Kernel::shutdown` before exiting.

## Release Tenon

Update the package version in `Cargo.toml` and commit the matching `Cargo.lock`.
Push the matching `v<version>` tag or run the [Release workflow](.github/workflows/release.yml)
on that commit. It runs the checks, tests and release builds before creating
a GitHub release with generated notes. Tenon uses Git tags for distribution
and disables publishing to Cargo registries.

## License

[GNU GPL version 3 or later](LICENSE).
