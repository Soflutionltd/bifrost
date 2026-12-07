//! Strict interpretation of the two single-result EWS answers whose verdict
//! decides who owns a streaming subscription: Subscribe and Unsubscribe.
//!
//! Every other EWS operation reads its answer through the general
//! `check_soap_fault` / `check_response_error` scan, which takes the first
//! error-classed message anywhere in the body and reads ids nowhere. That is
//! the wrong shape here twice over. A Subscribe answer the scan refuses (an
//! error message beside a success that names an id, or a malformed suffix
//! after it) still names a live server subscription, and the scan's refusal
//! used to discard the id, so Exchange kept the subscription until it timed
//! out. And an Unsubscribe verdict now RETIRES release debt on two codes
//! (see `ReleaseClaim::settle`), which needs the code to come from the
//! Unsubscribe result itself, not from wherever the scan found one.
//!
//! So this walker reads the document once, by its full local-name path
//! (`Envelope/Body/<Op>Response/ResponseMessages/<Op>ResponseMessage`),
//! and reports three things: every subscription id closed at the result
//! position (salvaged even from a document it refuses), the verdict, and
//! whether that verdict rests on one structurally sound outcome. Local
//! names only, like every EWS parser in this crate: the full path already
//! keeps a `Header` or a fault `detail` from contributing.

use bifrost_types::DiagnosticText;
use quick_xml::Reader;
use quick_xml::events::Event;

use super::streaming::local_name;
use super::{EwsError, SoapFaultCode, push_text, try_push_general_ref};

/// The element's `ResponseClass`, read over EVERY attribute: a malformed or
/// duplicated attribute, any unresolvable value, or the class given twice is
/// `Err` (the shared `extract_attribute` stops at the first match, so a
/// second, contradicting `ResponseClass` would go unseen). Absent is "".
fn response_class(start: &quick_xml::events::BytesStart<'_>) -> Result<String, String> {
    let mut class: Option<String> = None;
    for attr in start.attributes() {
        let attr = attr.map_err(|error| format!("malformed XML attribute: {error}"))?;
        let value = quick_xml::escape::unescape(&attr.value)
            .map(std::borrow::Cow::into_owned)
            .map_err(|error| format!("malformed XML attribute value: {error}"))?;
        if local_name(attr.key.as_ref()) == "ResponseClass" {
            if class.is_some() {
                return Err("ResponseClass given twice".to_string());
            }
            class = Some(value);
        }
    }
    Ok(class.unwrap_or_default())
}

/// Which single-result operation an answer belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SingleResultOp {
    Subscribe,
    Unsubscribe,
}

impl SingleResultOp {
    fn payload(self) -> &'static str {
        match self {
            Self::Subscribe => "SubscribeResponse",
            Self::Unsubscribe => "UnsubscribeResponse",
        }
    }

    fn message(self) -> &'static str {
        match self {
            Self::Subscribe => "SubscribeResponseMessage",
            Self::Unsubscribe => "UnsubscribeResponseMessage",
        }
    }
}

/// What one answer says.
#[derive(Debug)]
pub(crate) struct SingleResultAnswer {
    /// Every non-empty `SubscriptionId` occurrence closed directly under a
    /// result message, in document order, repeats included. Always empty for
    /// Unsubscribe. Collected up to the first point the document stops being
    /// readable, so ids before a malformed suffix survive.
    pub(crate) ids: Vec<String>,
    /// `Ok` only for exactly one well-formed result message classed
    /// `Success` with no code or `NoError` (and, for Subscribe, exactly one
    /// id occurrence) in an otherwise sound document.
    pub(crate) verdict: Result<(), EwsError>,
    /// The verdict rests on exactly one outcome (one result message, or one
    /// `Body/Fault`) in a complete, well-formed, structurally valid document.
    /// A classified error read out of a mixed or truncated answer is still
    /// reported, but is not sound: it may explain a failure, it may not
    /// retire debt.
    pub(crate) sound: bool,
}

/// One closed result message.
#[derive(Default)]
struct ResultMessage {
    class: String,
    /// Every `ResponseCode` child's text; more than one is ambiguous.
    codes: Vec<String>,
    text: String,
    ids: usize,
}

/// The longest element path any match arm names
/// (`Envelope/Body/<Op>Response/ResponseMessages/<Op>ResponseMessage`).
const MATCHED_DEPTH: usize = 5;

/// Which text the walker is capturing, by the element it belongs to.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Capture {
    Code,
    MessageText,
    SubscriptionId,
    FaultCode,
    FaultString,
}

pub(crate) fn interpret_single_result(body: &[u8], op: SingleResultOp) -> SingleResultAnswer {
    // Decode only the valid UTF-8 prefix: everything the walker reads is
    // then real text, and an invalid byte anywhere (read or not) makes the
    // answer malformed. An id closed before the bad byte is still salvaged.
    let (text, utf8_error) = match std::str::from_utf8(body) {
        Ok(text) => (text, None),
        Err(error) => (
            std::str::from_utf8(&body[..error.valid_up_to()]).unwrap_or_default(),
            Some(format!(
                "invalid UTF-8 at byte {} of the EWS {} answer",
                error.valid_up_to(),
                op.payload()
            )),
        ),
    };
    let mut walk = Walk::new(op);
    walk.run(text);
    walk.finish(utf8_error)
}

struct Walk {
    op: SingleResultOp,
    stack: Vec<String>,
    roots: usize,
    headers: usize,
    bodies: usize,
    payloads: usize,
    containers: usize,
    faults: usize,
    results: Vec<ResultMessage>,
    current: Option<ResultMessage>,
    capture: Option<Capture>,
    buf: String,
    ids: Vec<String>,
    fault_code: Option<String>,
    fault_string: String,
    fault_closed: bool,
    /// Direct `faultcode` children of the Body fault; more than one is
    /// ambiguous and makes the fault unsound.
    fault_codes: usize,
    structural: Option<String>,
    parse: Option<String>,
}

impl Walk {
    fn new(op: SingleResultOp) -> Self {
        Self {
            op,
            stack: Vec::new(),
            roots: 0,
            headers: 0,
            bodies: 0,
            payloads: 0,
            containers: 0,
            faults: 0,
            results: Vec::new(),
            current: None,
            capture: None,
            buf: String::new(),
            ids: Vec::new(),
            fault_code: None,
            fault_string: String::new(),
            fault_closed: false,
            fault_codes: 0,
            structural: None,
            parse: None,
        }
    }

    fn structural(&mut self, reason: String) {
        if self.structural.is_none() {
            self.structural = Some(reason);
        }
    }

    fn run(&mut self, text: &str) {
        let mut reader = Reader::from_str(text);
        loop {
            let event = match reader.read_event() {
                Ok(event) => event,
                Err(error) => {
                    self.parse = Some(format!("XML parse failed: {error}"));
                    return;
                }
            };
            let result = match event {
                Event::Start(ref start) => {
                    let local = local_name(start.name().as_ref()).to_string();
                    let class = response_class(start);
                    self.open(local, class)
                }
                Event::Empty(ref start) => {
                    let local = local_name(start.name().as_ref()).to_string();
                    let class = response_class(start);
                    self.open(local, class).and_then(|()| self.close())
                }
                Event::End(_) => self.close(),
                Event::Text(ref t) => {
                    let mut text = String::new();
                    push_text(t, &mut text).map(|()| self.text(&text))
                }
                Event::GeneralRef(ref r) => {
                    let mut text = String::new();
                    try_push_general_ref(r, &mut text).map(|()| self.text(&text))
                }
                Event::CData(ref data) => {
                    // Free text (a message or fault string) may be CDATA; a
                    // code or an id must be plain text.
                    if matches!(
                        self.capture,
                        Some(Capture::MessageText | Capture::FaultString)
                    ) {
                        // The reader runs over the validated UTF-8 prefix.
                        let text: &str = data.as_ref();
                        self.buf.push_str(text);
                    } else if let Some(capture) = self.capture.take() {
                        self.abandon_capture(capture, "carries CDATA");
                    } else if self.in_structure() {
                        self.structural("stray CDATA in the answer's structure".to_string());
                    }
                    Ok(())
                }
                Event::Eof => return,
                // A document type has no place in a SOAP answer, and a
                // declaration is valid only before the root.
                Event::DocType(_) => {
                    self.structural("a DOCTYPE in the answer".to_string());
                    Ok(())
                }
                Event::Decl(_) => {
                    if self.roots > 0 {
                        self.structural("an XML declaration after the root".to_string());
                    }
                    Ok(())
                }
                // Processing instructions and comments are valid anywhere
                // after the prolog and carry nothing.
                _ => Ok(()),
            };
            if let Err(reason) = result {
                self.parse = Some(reason);
                return;
            }
        }
    }

    fn text(&mut self, text: &str) {
        if self.capture.is_some() {
            self.buf.push_str(text);
        } else if !text.trim().is_empty() && self.in_structure() {
            // Outside the root, or directly inside a structural element
            // (Envelope, Body, the payload, ResponseMessages): stray text
            // there means the document is not the answer it looks like.
            self.structural("stray text in the answer's structure".to_string());
        }
    }

    /// Whether the walker sits outside the root or directly inside a
    /// structural element: Envelope, Body, the payload, ResponseMessages.
    fn in_structure(&self) -> bool {
        let structure = ["Envelope", "Body", self.op.payload(), "ResponseMessages"];
        self.stack.len() <= structure.len() && self.stack.iter().zip(structure).all(|(a, b)| a == b)
    }

    /// The element path the walker matches on, as local names. Only the
    /// first `MATCHED_DEPTH` levels can match any arm, so a deeper path is
    /// not materialized: an answer nesting ignored elements deeply costs
    /// linear time, not a stack copy per tag.
    fn path(&self) -> Option<Vec<&str>> {
        (self.stack.len() <= MATCHED_DEPTH).then(|| self.stack.iter().map(String::as_str).collect())
    }

    /// A captured element that turned out not to be plain text: its value is
    /// untrustworthy (an id built from part of it would be a different id),
    /// so it is dropped and the document is structurally invalid.
    fn abandon_capture(&mut self, capture: Capture, why: &str) {
        let name = match capture {
            Capture::Code => "ResponseCode",
            Capture::MessageText => "MessageText",
            Capture::SubscriptionId => "SubscriptionId",
            Capture::FaultCode => "faultcode",
            Capture::FaultString => "faultstring",
        };
        self.structural(format!("{name} {why}"));
        self.buf.clear();
    }

    fn open(&mut self, local: String, class: Result<String, String>) -> Result<(), String> {
        if let Some(capture) = self.capture.take() {
            self.abandon_capture(capture, "has a child element");
        }
        // Any element's attribute list must read cleanly (no malformed or
        // duplicated attribute, no unresolvable reference), not just the
        // result message's: the answer must be well formed to be sound.
        if let Err(reason) = &class {
            self.structural(format!("{local} {reason}"));
        }
        let payload = self.op.payload();
        let message = self.op.message();
        let owned = self
            .path()
            .map(|path| path.into_iter().map(str::to_owned).collect::<Vec<_>>());
        let path: Vec<&str> = owned.iter().flatten().map(String::as_str).collect();
        let path: &[&str] = if owned.is_some() { &path } else { &["(deep)"] };
        match path {
            [] => {
                self.roots += 1;
                if local != "Envelope" || self.roots > 1 {
                    self.structural(format!("unexpected root element {local}"));
                }
            }
            ["Envelope"] => match local.as_str() {
                "Header" => {
                    self.headers += 1;
                    if self.headers > 1 || self.bodies > 0 {
                        self.structural("a second Header, or a Header after the Body".into());
                    }
                }
                "Body" => self.bodies += 1,
                other => self.structural(format!("unexpected Envelope child {other}")),
            },
            ["Envelope", "Body"] => {
                if local == payload {
                    self.payloads += 1;
                } else if local == "Fault" {
                    self.faults += 1;
                } else {
                    self.structural(format!("unexpected Body child {local}"));
                }
            }
            ["Envelope", "Body", p] if *p == payload => {
                if local == "ResponseMessages" {
                    self.containers += 1;
                }
            }
            ["Envelope", "Body", p, "ResponseMessages"] if *p == payload => {
                if local == message {
                    // A class that cannot be read makes the answer unusable
                    // as a verdict, but hides nothing else: the walk goes on,
                    // so an id inside the message is still salvaged.
                    let class = class.unwrap_or_default();
                    self.current = Some(ResultMessage {
                        class,
                        ..ResultMessage::default()
                    });
                } else {
                    self.structural(format!("unexpected result {local}"));
                }
            }
            ["Envelope", "Body", p, "ResponseMessages", m] if *p == payload && *m == message => {
                self.capture = match local.as_str() {
                    "ResponseCode" => Some(Capture::Code),
                    "MessageText" => Some(Capture::MessageText),
                    "SubscriptionId" if self.op == SingleResultOp::Subscribe => {
                        Some(Capture::SubscriptionId)
                    }
                    _ => None,
                };
            }
            ["Envelope", "Body", "Fault"] => {
                self.capture = match local.as_str() {
                    "faultcode" => Some(Capture::FaultCode),
                    "faultstring" => Some(Capture::FaultString),
                    _ => None,
                };
            }
            _ => {}
        }
        self.buf.clear();
        self.stack.push(local);
        Ok(())
    }

    fn close(&mut self) -> Result<(), String> {
        if let Some(capture) = self.capture.take() {
            let value = self.buf.trim().to_string();
            self.buf.clear();
            match capture {
                Capture::Code => {
                    if let Some(current) = self.current.as_mut() {
                        current.codes.push(value);
                    }
                }
                Capture::MessageText => {
                    if let Some(current) = self.current.as_mut() {
                        current.text = value;
                    }
                }
                Capture::SubscriptionId => {
                    // Every occurrence counts against "exactly one", an
                    // empty one included; only a non-empty one is an id
                    // worth releasing.
                    if let Some(current) = self.current.as_mut() {
                        current.ids += 1;
                        if !value.is_empty() {
                            self.ids.push(value);
                        }
                    }
                }
                Capture::FaultCode => {
                    self.fault_codes += 1;
                    self.fault_code = Some(value);
                }
                Capture::FaultString => self.fault_string = value,
            }
        }
        let Some(local) = self.stack.pop() else {
            return Err("unbalanced end tag".to_string());
        };
        let payload = self.op.payload();
        let Some(path) = self.path() else {
            return Ok(());
        };
        let owned: Vec<String> = path.into_iter().map(str::to_owned).collect();
        let path: Vec<&str> = owned.iter().map(String::as_str).collect();
        match path.as_slice() {
            ["Envelope", "Body", p, "ResponseMessages"]
                if *p == payload && local == self.op.message() =>
            {
                if let Some(current) = self.current.take() {
                    self.results.push(current);
                }
            }
            ["Envelope", "Body"] if local == "Fault" => self.fault_closed = true,
            _ => {}
        }
        Ok(())
    }

    fn finish(mut self, utf8_error: Option<String>) -> SingleResultAnswer {
        if self.parse.is_none() && !self.stack.is_empty() {
            self.parse = Some(format!(
                "EWS {} answer ends inside {}",
                self.op.payload(),
                self.stack.join("/")
            ));
        }
        let unreadable = utf8_error.or(self.parse.take());
        let complete = unreadable.is_none() && self.structural.is_none() && self.roots == 1;
        let ids = std::mem::take(&mut self.ids);

        // 1. A closed SOAP fault directly under the Body.
        if self.fault_closed {
            let raw = self.fault_code.clone().unwrap_or_default();
            let code = if raw.is_empty() {
                SoapFaultCode::Unknown
            } else {
                SoapFaultCode::parse(&raw)
            };
            let detail = if self.fault_string.is_empty() {
                "Unknown SOAP fault".to_string()
            } else {
                self.fault_string.clone()
            };
            let sound = complete
                && self.bodies == 1
                && self.faults == 1
                && self.fault_codes == 1
                && self.payloads == 0
                && self.results.is_empty();
            return SingleResultAnswer {
                ids,
                verdict: Err(EwsError::SoapFault {
                    code,
                    detail: DiagnosticText::support_only(detail),
                }),
                sound,
            };
        }

        // 2. The first closed, error-classed result with one direct code.
        let shape_ok = complete
            && self.bodies == 1
            && self.payloads == 1
            && self.containers == 1
            && self.faults == 0
            && self.results.len() == 1;
        if let Some(error) = self.results.iter().find(|result| {
            result.class == "Error"
                && result.codes.len() == 1
                && !result.codes[0].is_empty()
                && result.codes[0] != "NoError"
        }) {
            let code = &error.codes[0];
            let detail = if error.text.is_empty() {
                format!("EWS ResponseCode {code}")
            } else {
                format!("{code}: {}", error.text)
            };
            return SingleResultAnswer {
                ids,
                verdict: Err(EwsError::SoapFault {
                    code: SoapFaultCode::parse(code),
                    detail: DiagnosticText::support_only(detail),
                }),
                sound: shape_ok,
            };
        }

        let malformed =
            |detail: String| Err(EwsError::MalformedXml(DiagnosticText::support_only(detail)));
        let op = self.op.payload();

        // 3. A document that cannot be read to its end, or is not shaped.
        if let Some(reason) = unreadable {
            return SingleResultAnswer {
                ids,
                verdict: malformed(format!("EWS {op} answer is malformed: {reason}")),
                sound: false,
            };
        }
        if let Some(reason) = self.structural.take() {
            return SingleResultAnswer {
                ids,
                verdict: malformed(format!("EWS {op} answer is malformed: {reason}")),
                sound: false,
            };
        }
        if !shape_ok {
            return SingleResultAnswer {
                ids,
                verdict: malformed(format!(
                    "EWS {op} answer carries {} result message(s), {} body(ies), {} payload(s) \
                     and {} ResponseMessages for one request",
                    self.results.len(),
                    self.bodies,
                    self.payloads,
                    self.containers
                )),
                sound: false,
            };
        }

        // 4. Exactly one result: it must be a coherent success.
        let result = &self.results[0];
        let coherent = result.class == "Success"
            && match result.codes.as_slice() {
                [] => true,
                [code] => code == "NoError",
                _ => false,
            };
        if !coherent {
            return SingleResultAnswer {
                ids,
                verdict: malformed(format!(
                    "EWS {op} result is ResponseClass=\"{}\" with ResponseCode {:?}",
                    result.class, result.codes
                )),
                sound: true,
            };
        }
        // One occurrence, and it must name something: an empty
        // `SubscriptionId` counts as an occurrence but is no id.
        if self.op == SingleResultOp::Subscribe && (result.ids != 1 || ids.len() != 1) {
            let n = result.ids;
            let detail = if ids.is_empty() {
                "EWS Subscribe returned no SubscriptionId".to_string()
            } else {
                format!("EWS Subscribe returned {n} subscription ids for one request")
            };
            return SingleResultAnswer {
                ids,
                verdict: malformed(detail),
                sound: true,
            };
        }
        SingleResultAnswer {
            ids,
            verdict: Ok(()),
            sound: true,
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
