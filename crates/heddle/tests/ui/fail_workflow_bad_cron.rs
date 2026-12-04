#[heddle::workflow(id = "daily", schedule = "every day")]
fn daily() -> heddle::Dag {
    heddle::Dag::new()
}

fn main() {}
