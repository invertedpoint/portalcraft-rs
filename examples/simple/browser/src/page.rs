//! The Yew page: one line of status.

use std::cell::RefCell;
use std::rc::Rc;

use tokio::sync::mpsc::UnboundedReceiver;
use wasm_bindgen_futures::spawn_local;
use yew::{Component, Context, Html, Properties, html};

pub enum UiEvent {
    Updated,
}

/// Render the page into `<body>`; it lives as long as the tab.
pub fn render(ui_events: UnboundedReceiver<UiEvent>) {
    let handle = yew::Renderer::<Page>::with_props(PageProps {
        ui_events: Rc::new(RefCell::new(Some(ui_events))),
    })
    .render();
    std::mem::forget(handle);
}

#[derive(Properties)]
pub struct PageProps {
    /// Taken once, by the first `create`.
    ui_events: Rc<RefCell<Option<UnboundedReceiver<UiEvent>>>>,
}

impl PartialEq for PageProps {
    fn eq(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.ui_events, &other.ui_events)
    }
}

pub struct Page {
    updated: bool,
}

impl Component for Page {
    type Message = UiEvent;
    type Properties = PageProps;

    fn create(ctx: &Context<Self>) -> Self {
        if let Some(mut ui_events) = ctx.props().ui_events.borrow_mut().take() {
            let link = ctx.link().clone();
            spawn_local(async move {
                while let Some(event) = ui_events.recv().await {
                    link.send_message(event);
                }
            });
        }
        Self { updated: false }
    }

    fn update(&mut self, _ctx: &Context<Self>, msg: Self::Message) -> bool {
        match msg {
            UiEvent::Updated => self.updated = true,
        }
        true
    }

    fn view(&self, _ctx: &Context<Self>) -> Html {
        html! {
            <main>
                <h1>{ "portalcraft" }</h1>
                <p>{ if self.updated {
                    "The server spoke, the view updated, and the dashboard closed."
                } else {
                    "Waiting for the server…"
                } }</p>
            </main>
        }
    }
}
