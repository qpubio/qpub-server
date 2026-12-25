#[cfg(test)]
mod tests {
    use crate::id::TenantId;
    use crate::pubsub::conn::ConnIdx;
    use crate::pubsub::sublist::{PatternCountDelta, Sublist};

    #[test]
    fn sublist_flap_emits_one_sub_and_one_unsub() {
        let list = Sublist::new();
        let t = TenantId(1);
        let (_, _, d1) = list.subscribe_new(t, ConnIdx(1), "chan");
        assert_eq!(d1, Some(PatternCountDelta::Gained));
        let (_, _, d2) = list.subscribe_new(t, ConnIdx(2), "chan");
        assert_eq!(d2, None);
        let (_, d3) = list.unsubscribe(t, ConnIdx(1), "chan");
        assert_eq!(d3, None);
        let (_, d4) = list.unsubscribe(t, ConnIdx(2), "chan");
        assert_eq!(d4, Some(PatternCountDelta::Lost));
    }
}
