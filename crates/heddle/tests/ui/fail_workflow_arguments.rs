#[heddle::workflow(id = "daily")]
fn daily(n: u32) -> heddle::Dag {
    let _ = n;
    heddle::Dag::new()
}

fn main() {}
