//! The stock `heddle` binary. It is itself a Heddle program (ADR-018): the
//! facade's `serve()` with every built-in operator linked and no operators or
//! workflows of its own, so every `#[heddle::main]` binary accepts the same
//! commands.

#[heddle::main]
async fn main() -> heddle::Result<()> {
    heddle::serve().run().await
}
