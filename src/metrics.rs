use std::{sync::Arc, time::Duration};

use prometheus_client::{
    encoding::{EncodeLabelSet, text::encode},
    metrics::{
        counter::Counter,
        family::Family,
        gauge::Gauge,
        histogram::{Histogram, exponential_buckets},
    },
    registry::Registry,
};

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ServerLabels {
    server: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ResultLabels {
    server: String,
    result: String,
}

#[derive(Clone)]
pub struct Metrics {
    registry: Arc<Registry>,
    polls: Family<ResultLabels, Counter>,
    queue_items: Family<ServerLabels, Counter>,
    matches: Family<ServerLabels, Counter>,
    removals: Family<ResultLabels, Counter>,
    poll_duration: Family<ServerLabels, Histogram>,
    last_success: Family<ServerLabels, Gauge<i64>>,
}

impl Metrics {
    pub fn new() -> Self {
        let polls = Family::<ResultLabels, Counter>::default();
        let queue_items = Family::<ServerLabels, Counter>::default();
        let matches = Family::<ServerLabels, Counter>::default();
        let removals = Family::<ResultLabels, Counter>::default();
        let poll_duration = Family::<ServerLabels, Histogram>::new_with_constructor(|| {
            Histogram::new(exponential_buckets(0.05, 2.0, 12))
        });
        let last_success = Family::<ServerLabels, Gauge<i64>>::default();

        let mut registry = Registry::default();
        registry.register("cleanrr_polls", "Completed Arr queue polls.", polls.clone());
        registry.register(
            "cleanrr_queue_items",
            "Queue items inspected by cleanrr.",
            queue_items.clone(),
        );
        registry.register(
            "cleanrr_matches",
            "Queue items matching the cleanup policy.",
            matches.clone(),
        );
        registry.register(
            "cleanrr_removals",
            "Cleanup attempts by outcome.",
            removals.clone(),
        );
        registry.register(
            "cleanrr_poll_duration_seconds",
            "Time spent polling and processing an Arr queue.",
            poll_duration.clone(),
        );
        registry.register(
            "cleanrr_last_success_unixtime",
            "Unix timestamp of the last successful queue poll.",
            last_success.clone(),
        );

        Self {
            registry: Arc::new(registry),
            polls,
            queue_items,
            matches,
            removals,
            poll_duration,
            last_success,
        }
    }

    pub fn record_poll_success(&self, server: &str, duration: Duration, timestamp: i64) {
        self.record_poll(server, "success", duration);
        self.last_success
            .get_or_create(&server_labels(server))
            .set(timestamp);
    }

    pub fn record_poll_error(&self, server: &str, duration: Duration) {
        self.record_poll(server, "error", duration);
    }

    fn record_poll(&self, server: &str, result: &str, duration: Duration) {
        self.polls
            .get_or_create(&result_labels(server, result))
            .inc();
        self.poll_duration
            .get_or_create(&server_labels(server))
            .observe(duration.as_secs_f64());
    }

    pub fn add_queue_items(&self, server: &str, count: usize) {
        self.queue_items
            .get_or_create(&server_labels(server))
            .inc_by(count as u64);
    }

    pub fn add_matches(&self, server: &str, count: usize) {
        self.matches
            .get_or_create(&server_labels(server))
            .inc_by(count as u64);
    }

    pub fn record_removal(&self, server: &str, result: &str) {
        self.removals
            .get_or_create(&result_labels(server, result))
            .inc();
    }

    pub fn encode(&self) -> Result<String, std::fmt::Error> {
        let mut body = String::new();
        encode(&mut body, &self.registry)?;
        Ok(body)
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

fn server_labels(server: &str) -> ServerLabels {
    ServerLabels {
        server: server.to_owned(),
    }
}

fn result_labels(server: &str, result: &str) -> ResultLabels {
    ResultLabels {
        server: server.to_owned(),
        result: result.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exposes_prometheus_metrics() {
        let metrics = Metrics::new();
        metrics.add_queue_items("movies", 3);
        metrics.add_matches("movies", 1);
        metrics.record_removal("movies", "removed");
        metrics.record_poll_success("movies", Duration::from_millis(10), 123);

        let output = metrics.encode().unwrap();
        assert!(output.contains("cleanrr_polls_total"));
        assert!(output.contains("server=\"movies\""));
        assert!(!output.contains("kind="));
        assert!(output.contains("cleanrr_last_success_unixtime"));
    }

    #[test]
    fn only_a_successful_poll_updates_the_last_success_time() {
        let metrics = Metrics::new();
        metrics.record_poll_success("movies", Duration::from_millis(10), 123);
        metrics.record_poll_error("movies", Duration::from_millis(10));
        metrics.record_poll_error("tv", Duration::from_millis(10));

        let output = metrics.encode().unwrap();
        for line in [
            "cleanrr_polls_total{server=\"movies\",result=\"success\"} 1",
            "cleanrr_polls_total{server=\"movies\",result=\"error\"} 1",
            "cleanrr_polls_total{server=\"tv\",result=\"error\"} 1",
            "cleanrr_poll_duration_seconds_count{server=\"movies\"} 2",
            "cleanrr_last_success_unixtime{server=\"movies\"} 123",
        ] {
            assert!(output.lines().any(|found| found == line), "{line}");
        }
        assert!(!output.contains("cleanrr_last_success_unixtime{server=\"tv\"}"));
    }
}
