#[derive(Copy, Clone, Debug, Default)]
pub(crate) struct QecDemand {
    pub(crate) ctrl: f64,
    pub(crate) decode: f64,
    pub(crate) syndrome_link: f64,
    pub(crate) feedback_link: f64,
}

impl QecDemand {
    pub(crate) const KEYS: [&'static str; 4] = ["ctrl", "decode", "syndrome_link", "feedback_link"];

    pub(crate) fn get(&self, key: &str) -> f64 {
        match key {
            "ctrl" => self.ctrl,
            "decode" => self.decode,
            "syndrome_link" => self.syndrome_link,
            "feedback_link" => self.feedback_link,
            _ => 0.0,
        }
    }

    pub(crate) fn add_assign_key(&mut self, key: &str, value: f64) {
        match key {
            "ctrl" => self.ctrl += value,
            "decode" => self.decode += value,
            "syndrome_link" => self.syndrome_link += value,
            "feedback_link" => self.feedback_link += value,
            _ => {}
        }
    }

    pub(crate) fn sub_assign_key_clamped(&mut self, key: &str, value: f64) {
        match key {
            "ctrl" => self.ctrl = (self.ctrl - value).max(0.0),
            "decode" => self.decode = (self.decode - value).max(0.0),
            "syndrome_link" => self.syndrome_link = (self.syndrome_link - value).max(0.0),
            "feedback_link" => self.feedback_link = (self.feedback_link - value).max(0.0),
            _ => {}
        }
    }
}
