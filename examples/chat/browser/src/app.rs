//! The page: posts, a status line, and a composer.

use std::cell::RefCell;
use std::rc::Rc;

use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use wasm_bindgen_futures::spawn_local;
use web_sys::{HtmlInputElement, InputEvent, KeyboardEvent};
use yew::{Component, Context, Html, Properties, TargetCast, html};

use crate::chat_view::UiEvent;
use crate::composer::Draft;
use crate::post::Post;

/// Render the page into `<body>`; it lives as long as the tab.
pub fn render(drafts: UnboundedSender<Draft>, events: UnboundedReceiver<UiEvent>) {
    let handle = yew::Renderer::<App>::with_props(Props {
        drafts,
        events: Rc::new(RefCell::new(Some(events))),
    })
    .render();
    std::mem::forget(handle);
}

#[derive(Properties)]
pub struct Props {
    pub drafts: UnboundedSender<Draft>,
    /// Taken once, by the first `create`.
    pub events: Rc<RefCell<Option<UnboundedReceiver<UiEvent>>>>,
}

impl PartialEq for Props {
    fn eq(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.events, &other.events)
    }
}

pub enum Msg {
    Event(UiEvent),
    SetAuthor(String),
    SetText(String),
    Send,
}

pub struct App {
    posts: Vec<Post>,
    /// Whether this page has its history; later replays are for tabs that opened after it.
    replayed: bool,
    status: String,
    author: String,
    text: String,
}

impl Component for App {
    type Message = Msg;
    type Properties = Props;

    fn create(ctx: &Context<Self>) -> Self {
        if let Some(mut events) = ctx.props().events.borrow_mut().take() {
            let link = ctx.link().clone();
            spawn_local(async move {
                while let Some(event) = events.recv().await {
                    link.send_message(Msg::Event(event));
                }
            });
        }
        Self {
            posts: Vec::new(),
            replayed: false,
            status: "connecting…".to_string(),
            author: format!("guest-{:04}", (js_sys::Math::random() * 10_000.0) as u32),
            text: String::new(),
        }
    }

    fn update(&mut self, ctx: &Context<Self>, msg: Self::Message) -> bool {
        match msg {
            Msg::Event(UiEvent::Posted(post)) => self.posts.push(post),
            Msg::Event(UiEvent::Replayed(posts)) => {
                if self.replayed {
                    return false;
                }
                self.posts = posts;
                self.replayed = true;
            }
            Msg::Event(UiEvent::Opened) => self.status = "connected".to_string(),
            Msg::Event(UiEvent::Closed(reason)) => {
                self.status = format!("disconnected: {reason} — reload to reconnect");
            }
            Msg::SetAuthor(author) => {
                self.author = author;
                return false;
            }
            Msg::SetText(text) => {
                self.text = text;
                return false;
            }
            Msg::Send => {
                if self.text.trim().is_empty() {
                    return false;
                }
                let text = std::mem::take(&mut self.text);
                let _ = ctx.props().drafts.send(Draft {
                    author: self.author.clone(),
                    text,
                });
            }
        }
        true
    }

    fn view(&self, ctx: &Context<Self>) -> Html {
        let link = ctx.link();
        html! {
            <main>
                <h1>{ "portalcraft chat" }</h1>
                <p class="status">{ &self.status }</p>
                <ul class="posts">
                    { for self.posts.iter().map(|post| html! {
                        <li><b>{ &post.author }</b>{ ": " }{ &post.text }</li>
                    }) }
                </ul>
                <input
                    placeholder="name"
                    value={ self.author.clone() }
                    oninput={ link.callback(|event: InputEvent| {
                        Msg::SetAuthor(event.target_unchecked_into::<HtmlInputElement>().value())
                    }) }
                />
                <input
                    id="message"
                    placeholder="message"
                    value={ self.text.clone() }
                    oninput={ link.callback(|event: InputEvent| {
                        Msg::SetText(event.target_unchecked_into::<HtmlInputElement>().value())
                    }) }
                    onkeydown={ link.batch_callback(|event: KeyboardEvent| {
                        (event.key() == "Enter").then_some(Msg::Send)
                    }) }
                />
                <button onclick={ link.callback(|_| Msg::Send) }>{ "Send" }</button>
            </main>
        }
    }
}
