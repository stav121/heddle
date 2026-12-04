#[heddle::workflow(id = "daily", every = "10m", manual)]
fn daily() -> heddle::Dag {
    heddle::Dag::new()
}

fn main() {}
