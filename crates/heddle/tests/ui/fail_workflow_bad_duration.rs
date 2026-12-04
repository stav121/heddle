#[heddle::workflow(id = "daily", every = "ten minutes")]
fn daily() -> heddle::Dag {
    heddle::Dag::new()
}

fn main() {}
