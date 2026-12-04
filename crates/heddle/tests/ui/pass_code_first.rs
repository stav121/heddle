// Every path is through `heddle`.
use heddle::prelude::*;

struct Greeting(String);

#[heddle::step(timeout = "5s")]
async fn compose(run: &Run) -> StepResult<Greeting> {
    Ok(Greeting(format!("hello for {}", run.date())))
}

#[heddle::step]
async fn print(greeting: &Greeting) -> StepResult<()> {
    let _ = &greeting.0;
    Ok(())
}

#[heddle::workflow(id = "hello", every = "5m", tags = ["demo"], params(loud = true))]
fn hello() -> Dag {
    Dag::new().node(compose).node(print)
}

fn main() {
    assert_eq!(hello().attrs().unwrap().id, "hello");
}
