#[heddle::workflow(every = "10m")]
fn daily() -> heddle::Dag {
    heddle::Dag::new()
}

fn main() {}
