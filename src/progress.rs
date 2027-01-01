use std::collections::HashMap;

pub struct Layers {
    from: u8,
    to: u8,
    last: u8,
    layers: HashMap<String, bool>,
}

impl Layers {
    pub fn new(from: u8, to: u8) -> Self {
        Self { from, to, last: from, layers: HashMap::new() }
    }

    pub fn update(&mut self, line: &str) -> Option<u8> {
        let (layer, status) = line.trim().split_once(' ')?;
        let status = status.trim_start();
        let starts = |words: &[&str]| words.iter().any(|w| status.starts_with(w));
        let done = if starts(&["Pull complete", "Already exists"]) {
            true
        } else if starts(&["Pulling fs layer", "Waiting", "Downloading", "Download complete", "Extracting"]) {
            false
        } else {
            return None;
        };
        *self.layers.entry(layer.to_string()).or_insert(false) |= done;
        let finished = self.layers.values().filter(|d| **d).count();
        let span = usize::from(self.to - self.from);
        let percent = self.from + (span * finished / self.layers.len()) as u8;

        (percent > self.last).then(|| {
            self.last = percent;
            percent
        })
    }
}
