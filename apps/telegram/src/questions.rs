use cooplet_protocol::{AnswerPayload, QuestionMode};

use crate::{
    bot::{Button, ReplyMarkup},
    store::{Card, Closure},
    text::{MESSAGE_LIMIT, truncate},
};

pub fn mark_up(card: &Card) -> ReplyMarkup {
    if card.question.mode == QuestionMode::Text {
        return ReplyMarkup::force_reply();
    }
    let mut rows: Vec<Vec<Button>> = card
        .question
        .options
        .iter()
        .enumerate()
        .map(|(idx, option)| {
            let text = if card.question.mode == QuestionMode::Multi {
                let state = if card.selected.contains(&idx) {
                    "[x]"
                } else {
                    "[ ]"
                };
                format!("{state} {}", option.label)
            } else {
                option.label.clone()
            };
            Button::new(text, format!("q:{}:{idx}", card.id))
                .into_iter()
                .collect()
        })
        .collect();
    if card.question.mode == QuestionMode::Multi {
        let mut actions = Vec::new();
        if !card.selected.is_empty() {
            actions.extend(Button::new("Submit", format!("q:{}:submit", card.id)));
        }
        actions.extend(Button::new("Cancel", format!("q:{}:cancel", card.id)));
        rows.push(actions);
    }
    ReplyMarkup::inline(rows)
}

pub fn prompt(card: &Card) -> String {
    let instruction = match card.question.mode {
        QuestionMode::Text => "\n\nReply to this message to answer.",
        QuestionMode::Single if card.question.allow_free_text => {
            "\n\nChoose an option or reply with text."
        }
        QuestionMode::Single => "",
        QuestionMode::Multi if card.question.allow_free_text => {
            "\n\nSelect options and press Submit. Reply with text to add a comment."
        }
        QuestionMode::Multi => "\n\nSelect options and press Submit.",
    };
    let mut text = format!("{}\n{}", card.heading, card.question.prompt);
    for option in &card.question.options {
        if let Some(description) = &option.description {
            text.push_str(&format!("\n{}: {description}", option.label));
        }
    }
    if card.comment.is_some() {
        text.push_str("\n\nComment saved.");
    }
    let budget = MESSAGE_LIMIT - instruction.encode_utf16().count();
    format!("{}{instruction}", truncate(&text, budget))
}

pub fn summary(card: &Card, answer: &AnswerPayload) -> String {
    let mut selected = Vec::new();
    for id in &answer.selected_option_ids {
        selected.push(
            card.question
                .options
                .iter()
                .find(|option| option.id == *id)
                .map_or(id.as_str(), |option| option.label.as_str()),
        );
    }
    selected.extend(answer.text.as_deref());
    selected.join(", ")
}

pub fn closure_text(card: &Card, closure: &Closure) -> String {
    let text = match closure {
        Closure::Answered { answer, .. } => format!("✓ Answer: {}", summary(card, answer)),
        Closure::AnsweredElsewhere { .. } => {
            "This question was already answered in Cooplet.".to_owned()
        }
        Closure::Stale => "This question is stale. Check Cooplet for the current state.".to_owned(),
        Closure::Expired => "This question has expired.".to_owned(),
    };
    truncate(&text, MESSAGE_LIMIT)
}
