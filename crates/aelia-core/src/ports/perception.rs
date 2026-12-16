use aelia_domain::{IngressError, IngressReceipt, MessageEvent};

pub trait IngressPort {
    fn submit(&mut self, event: MessageEvent) -> Result<IngressReceipt, IngressError>;
}
