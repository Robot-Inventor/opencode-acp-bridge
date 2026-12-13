//! The OpenCode TUI's turn tok/s footer, ported from `SessionTurn.tokensPerSecond`
//! (`packages/util/src/session-turn.ts`) so the footer shows the value the TUI
//! would show for the same turn.

use crate::dto;

/// Providers can deliver tokens generated before their first output event, such
/// as a buffered tool call, in one burst; dividing those tokens by the burst
/// alone reports rates no provider decodes at.
const MAX_DECODE_TOKENS_PER_SECOND: f64 = 3_000.0;

/// Streamed reasoning text shorter than this per reported reasoning token means
/// the provider reasoned out of view, as with hidden or summarized thinking.
/// Full reasoning streams at roughly 1.5 to 4 characters per token.
const MIN_REASONING_CHARACTERS_PER_TOKEN: f64 = 1.0;

/// The `---` + tok/s footer chunk for the turn ending at the last assistant
/// record of the chronologically ordered `history`, together with that record's
/// id. None when the TUI would hide the footer: no measurable output, or a step
/// without a stream boundary.
pub fn footer(history: &[dto::MessageRecord]) -> Option<(String, String)> {
    let index = history
        .iter()
        .rposition(|record| record.kind == "assistant")?;
    let value = tokens_per_second(history, index)?;
    Some((
        format!("\n\n---\n\n*{value:.1} tok/s*"),
        history[index].id.clone(),
    ))
}

/// Output and reasoning tokens per second across the steps of the turn ending
/// at `message_index`. Each step counts from its first streamed token to the
/// end of the response body, so the wait for that first token is not divided
/// into the output rate; a step counts from request dispatch instead when some
/// of its tokens were generated before its first output event — reasoning out
/// of view, an undecodable burst, or a step recorded before `time.firstToken`
/// existed.
pub fn tokens_per_second(history: &[dto::MessageRecord], message_index: usize) -> Option<f64> {
    let steps = turn_steps(history, message_index);
    if steps.is_empty() {
        return None;
    }
    let mut total_ms = 0.0;
    for step in &steps {
        let time = step.time.as_ref()?;
        let streamed = time.streamed?;
        let request = streamed.saturating_sub(time.created.unwrap_or_default()) as f64;
        let duration_ms = match time.first_token {
            None => request,
            Some(_) if hidden_reasoning(step) => request,
            Some(first_token) => {
                let decode = streamed.saturating_sub(first_token) as f64;
                if step_tokens(step) > decode / 1_000.0 * MAX_DECODE_TOKENS_PER_SECOND {
                    request
                } else {
                    decode
                }
            }
        };
        total_ms += duration_ms;
    }
    let output: f64 = steps.iter().map(|step| step_tokens(step)).sum();
    if output <= 0.0 || total_ms <= 0.0 {
        return None;
    }
    // Aggregate before dividing so each step is weighted by its provider-active duration.
    Some(output / (total_ms / 1_000.0))
}

fn hidden_reasoning(step: &dto::MessageRecord) -> bool {
    let reasoning = step
        .tokens
        .as_ref()
        .and_then(|tokens| tokens.reasoning)
        .unwrap_or_default();
    if reasoning == 0 {
        return false;
    }
    let Some(content) = &step.content else {
        return false;
    };
    let streamed: usize = content
        .iter()
        .map(|part| match part {
            dto::Part::Reasoning { text, .. } => text.chars().count(),
            _ => 0,
        })
        .sum();
    (streamed as f64) < reasoning as f64 * MIN_REASONING_CHARACTERS_PER_TOKEN
}

fn step_tokens(step: &dto::MessageRecord) -> f64 {
    let output = step
        .tokens
        .as_ref()
        .and_then(|tokens| tokens.output)
        .unwrap_or_default();
    let reasoning = step
        .tokens
        .as_ref()
        .and_then(|tokens| tokens.reasoning)
        .unwrap_or_default();
    (output + reasoning) as f64
}

fn turn_steps(history: &[dto::MessageRecord], message_index: usize) -> Vec<&dto::MessageRecord> {
    let end = message_index + 1;
    let start = (input_index(history, end) + 1) as usize;
    history[start..end]
        .iter()
        .filter(|record| record.kind == "assistant")
        .collect()
}

/// The turn boundary: the nearest input in sessions without idle markers,
/// otherwise the first input after the previous idle marker.
fn input_index(history: &[dto::MessageRecord], end: usize) -> isize {
    let legacy = history.iter().all(|record| record.kind != "idle");
    let mut input: isize = -1;
    for index in (0..end).rev() {
        let record = &history[index];
        if record.kind == "idle" {
            return input;
        }
        if record.kind != "user" && record.kind != "synthetic" {
            continue;
        }
        if legacy {
            return index as isize;
        }
        input = index as isize;
    }
    input
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input(id: &str, created: u64) -> dto::MessageRecord {
        dto::MessageRecord {
            kind: "user".into(),
            id: id.into(),
            time: Some(dto::MessageTime {
                created: Some(created),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn marker(kind: &str, id: &str, created: u64) -> dto::MessageRecord {
        dto::MessageRecord {
            kind: kind.into(),
            id: id.into(),
            time: Some(dto::MessageTime {
                created: Some(created),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn step(
        id: &str,
        created: u64,
        first_token: Option<u64>,
        streamed: Option<u64>,
        output: u64,
        reasoning: u64,
    ) -> dto::MessageRecord {
        dto::MessageRecord {
            kind: "assistant".into(),
            id: id.into(),
            time: Some(dto::MessageTime {
                created: Some(created),
                first_token,
                streamed,
                completed: None,
            }),
            tokens: Some(dto::Usage {
                output: Some(output),
                reasoning: Some(reasoning),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn with_reasoning_text(mut step: dto::MessageRecord, text: &str) -> dto::MessageRecord {
        step.content = Some(vec![dto::Part::Reasoning {
            text: text.to_string(),
            state: None,
            time: None,
        }]);
        step
    }

    #[test]
    fn measures_decode_throughput_from_the_first_streamed_token() {
        let history = [
            input("u1", 1_000),
            step("a1", 6_000, Some(8_000), Some(10_000), 20, 5),
            step("a2", 24_000, Some(25_000), Some(28_000), 30, 10),
        ];

        // 65 tokens over the 5s the provider spent streaming them, not the 10s
        // that include waiting for the first.
        assert_eq!(tokens_per_second(&history, 2), Some(13.0));
    }

    #[test]
    fn falls_back_to_the_request_window_for_steps_recorded_without_a_first_token() {
        let history = [
            input("u1", 1_000),
            step("a1", 6_000, None, Some(10_000), 20, 5),
            step("a2", 24_000, Some(25_000), Some(28_000), 30, 10),
        ];

        // The old step counts its 4s request window, the new one its 3s decode window.
        assert_eq!(tokens_per_second(&history, 2), Some(65.0 / 7.0));
    }

    #[test]
    fn falls_back_to_the_request_window_when_tokens_arrive_in_a_burst_after_the_first_token() {
        let burst = step("a1", 0, Some(3_600), Some(3_613), 36, 200);
        let streamed = step("a2", 5_000, Some(6_000), Some(9_000), 300, 0);
        let history = [input("u1", 0), burst, streamed];

        // 536 tokens over the burst step's 3.613s request window plus the
        // streamed step's 3s decode window.
        assert_eq!(tokens_per_second(&history, 2), Some(536.0 / 6.613));
    }

    #[test]
    fn falls_back_to_the_request_window_when_reasoning_happened_out_of_view() {
        // 20s of hidden reasoning (4,000 tokens, a short summary), then 300
        // output tokens streamed over 3s.
        let hidden = with_reasoning_text(
            step("a1", 0, Some(20_000), Some(23_000), 300, 4_000),
            "Planned the patch.",
        );
        let history = [input("u1", 0), hidden];

        // 4,300 tokens over the 23s request window, not ~1,430 tok/s over the
        // 3s after the first token.
        assert_eq!(tokens_per_second(&history, 1), Some(4_300.0 / 23.0));

        // Reasoning that streamed in full keeps the decode window.
        let full = with_reasoning_text(
            step("a1", 0, Some(20_000), Some(23_000), 300, 4_000),
            &"x".repeat(16_000),
        );
        let history = [input("u1", 0), full];
        assert_eq!(tokens_per_second(&history, 1), Some(4_300.0 / 3.0));
    }

    #[test]
    fn measures_request_throughput_including_reasoning_without_tool_time() {
        let history = [
            input("u1", 1_000),
            step("a1", 6_000, None, Some(10_000), 20, 5),
            step("a2", 24_000, None, Some(30_000), 30, 10),
        ];

        // 65 tokens over the 4s + 6s request windows; the tool idle time
        // between the steps (10s → 24s) is not divided into the rate.
        assert_eq!(tokens_per_second(&history, 2), Some(6.5));
    }

    #[test]
    fn omits_turn_throughput_when_a_stream_boundary_is_unavailable() {
        let history = [step("a1", 1, None, None, 20, 0)];
        assert_eq!(tokens_per_second(&history, 0), None);
    }

    #[test]
    fn omits_turn_throughput_when_any_step_lacks_a_stream_boundary() {
        let history = [
            input("u1", 1_000),
            step("a1", 6_000, None, None, 20, 5),
            step("a2", 24_000, None, Some(30_000), 30, 10),
        ];

        assert_eq!(tokens_per_second(&history, 2), None);
    }

    #[test]
    fn measures_a_marker_era_turn_from_its_first_prompt_across_steers() {
        let history = [
            input("old-input", 0),
            step("old-step", 1_000, None, Some(2_000), 5, 0),
            marker("idle", "idle-1", 3_500),
            input("input", 4_000),
            step("first-step", 5_000, None, Some(6_000), 10, 0),
            input("steer", 7_500),
            step("a2", 8_000, None, Some(9_000), 20, 0),
        ];

        // The idle marker stops the backward scan at "input", so the steered
        // turn covers first-step and a2: 30 tokens over 2s.
        assert_eq!(tokens_per_second(&history, 6), Some(15.0));
    }

    #[test]
    fn measures_a_legacy_turn_from_its_nearest_prompt() {
        let history = [
            input("old-input", 0),
            step("old-step", 1_000, None, Some(2_000), 5, 0),
            input("input", 4_000),
            step("first-step", 5_000, None, Some(6_000), 10, 0),
            input("steer", 7_500),
            step("a2", 8_000, None, Some(9_000), 20, 0),
        ];

        // No idle markers anywhere: the turn boundary is the nearest input,
        // so only a2 counts: 20 tokens over 1s.
        assert_eq!(tokens_per_second(&history, 5), Some(20.0));
    }

    #[test]
    fn footer_formats_the_last_assistant_message_rate() {
        let history = [
            input("u1", 1_000),
            step("a1", 6_000, Some(8_000), Some(10_000), 20, 5),
            step("a2", 24_000, Some(25_000), Some(28_000), 30, 10),
            marker("idle", "i1", 30_000),
        ];

        let (text, id) = footer(&history).expect("footer present");
        assert_eq!(text, "\n\n---\n\n*13.0 tok/s*");
        assert_eq!(id, "a2");
    }

    #[test]
    fn footer_is_omitted_without_a_stream_boundary_or_output() {
        let unstreamed = [input("u1", 1_000), step("a1", 6_000, None, None, 20, 5)];
        assert_eq!(footer(&unstreamed), None);

        let no_output = [
            input("u1", 1_000),
            step("a1", 6_000, None, Some(9_000), 0, 0),
        ];
        assert_eq!(footer(&no_output), None);

        let empty: [dto::MessageRecord; 0] = [];
        assert_eq!(footer(&empty), None);
    }
}
