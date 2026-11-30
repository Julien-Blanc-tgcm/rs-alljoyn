use std::fmt;

use quick_xml::{
    events::{BytesStart, Event},
    Reader,
};

const MAX_SIGNATURE_LEN: usize = 255;
const MAX_SIGNATURE_DEPTH: usize = 32;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypeSignature(String);

impl TypeSignature {
    pub fn parse(signature: &str) -> Result<Self, SignatureError> {
        if signature.len() > MAX_SIGNATURE_LEN {
            return Err(SignatureError(
                "type signature is longer than 255 bytes".to_owned(),
            ));
        }
        let mut parser = SignatureParser {
            bytes: signature.as_bytes(),
            offset: 0,
        };
        parser.parse_type(false, 0)?;
        if parser.offset != parser.bytes.len() {
            return Err(SignatureError(
                "argument type must contain exactly one complete type".to_owned(),
            ));
        }
        Ok(Self(signature.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for TypeSignature {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignatureError(String);

impl fmt::Display for SignatureError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for SignatureError {}

struct SignatureParser<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl SignatureParser<'_> {
    fn parse_type(&mut self, dict_entry_allowed: bool, depth: usize) -> Result<(), SignatureError> {
        if depth > MAX_SIGNATURE_DEPTH {
            return Err(SignatureError(
                "type signature nesting is too deep".to_owned(),
            ));
        }
        let Some(byte) = self.bytes.get(self.offset).copied() else {
            return Err(SignatureError("incomplete type signature".to_owned()));
        };
        match byte {
            b'y' | b'b' | b'n' | b'q' | b'i' | b'u' | b'x' | b't' | b'd' | b's' | b'o' | b'g'
            | b'h' | b'v' => self.offset += 1,
            b'a' => {
                self.offset += 1;
                self.parse_type(true, depth + 1)?;
            }
            b'(' => {
                self.offset += 1;
                let mut fields = 0;
                while self.bytes.get(self.offset) != Some(&b')') {
                    if self.offset >= self.bytes.len() {
                        return Err(SignatureError("unterminated struct type".to_owned()));
                    }
                    self.parse_type(false, depth + 1)?;
                    fields += 1;
                }
                if fields == 0 {
                    return Err(SignatureError("struct type must not be empty".to_owned()));
                }
                self.offset += 1;
            }
            b'{' if dict_entry_allowed => {
                self.offset += 1;
                self.parse_dict_key()?;
                self.parse_type(false, depth + 1)?;
                if self.bytes.get(self.offset) != Some(&b'}') {
                    return Err(SignatureError(
                        "unterminated dictionary entry type".to_owned(),
                    ));
                }
                self.offset += 1;
            }
            _ => {
                return Err(SignatureError(format!(
                    "invalid type code at byte {}",
                    self.offset
                )));
            }
        }
        Ok(())
    }

    fn parse_dict_key(&mut self) -> Result<(), SignatureError> {
        let Some(byte) = self.bytes.get(self.offset).copied() else {
            return Err(SignatureError(
                "dictionary entry has no key type".to_owned(),
            ));
        };
        if !matches!(
            byte,
            b'y' | b'b'
                | b'n'
                | b'q'
                | b'i'
                | b'u'
                | b'x'
                | b't'
                | b'd'
                | b's'
                | b'o'
                | b'g'
                | b'h'
        ) {
            return Err(SignatureError(
                "dictionary key must have a basic type".to_owned(),
            ));
        }
        self.offset += 1;
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArgumentDirection {
    In,
    Out,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Argument {
    pub name: Option<String>,
    pub signature: TypeSignature,
    pub direction: ArgumentDirection,
    pub annotations: Vec<Annotation>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Annotation {
    pub name: String,
    pub value: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Method {
    pub name: String,
    pub arguments: Vec<Argument>,
    pub annotations: Vec<Annotation>,
}

impl Method {
    pub fn input_signature(&self) -> String {
        self.signature_for(ArgumentDirection::In)
    }

    pub fn output_signature(&self) -> String {
        self.signature_for(ArgumentDirection::Out)
    }

    fn signature_for(&self, direction: ArgumentDirection) -> String {
        self.arguments
            .iter()
            .filter(|argument| argument.direction == direction)
            .map(|argument| argument.signature.as_str())
            .collect()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Signal {
    pub name: String,
    pub arguments: Vec<Argument>,
    pub annotations: Vec<Annotation>,
}

impl Signal {
    pub fn signature(&self) -> String {
        self.arguments
            .iter()
            .map(|argument| argument.signature.as_str())
            .collect()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PropertyAccess {
    Read,
    Write,
    ReadWrite,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Property {
    pub name: String,
    pub signature: TypeSignature,
    pub access: PropertyAccess,
    pub annotations: Vec<Annotation>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Interface {
    pub name: String,
    pub methods: Vec<Method>,
    pub signals: Vec<Signal>,
    pub properties: Vec<Property>,
    pub annotations: Vec<Annotation>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Node {
    pub name: Option<String>,
    pub interfaces: Vec<Interface>,
    pub child_nodes: Vec<Node>,
    pub annotations: Vec<Annotation>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IntrospectionError {
    Xml(String),
    MissingAttribute {
        element: &'static str,
        attribute: &'static str,
    },
    InvalidAttribute {
        element: &'static str,
        attribute: &'static str,
        value: String,
    },
    InvalidSignature {
        signature: String,
        reason: String,
    },
    UnexpectedStructure(String),
    MissingRootNode,
    UnclosedElements,
}

impl fmt::Display for IntrospectionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Xml(error) => write!(formatter, "invalid introspection XML: {error}"),
            Self::MissingAttribute { element, attribute } => {
                write!(
                    formatter,
                    "<{element}> is missing the {attribute:?} attribute"
                )
            }
            Self::InvalidAttribute {
                element,
                attribute,
                value,
            } => write!(
                formatter,
                "invalid {attribute:?} value {value:?} on <{element}>"
            ),
            Self::InvalidSignature { signature, reason } => {
                write!(formatter, "invalid argument type {signature:?}: {reason}")
            }
            Self::UnexpectedStructure(reason) => formatter.write_str(reason),
            Self::MissingRootNode => formatter.write_str("introspection XML has no root node"),
            Self::UnclosedElements => {
                formatter.write_str("introspection XML has unclosed elements")
            }
        }
    }
}

impl std::error::Error for IntrospectionError {}

/// Parses D-Bus/AllJoyn introspection XML into a typed object tree.
pub fn parse(xml: &str) -> Result<Node, IntrospectionError> {
    let mut reader = Reader::from_str(xml);
    reader.config_mut().trim_text(true);
    let mut frames = Vec::new();
    let mut root = None;

    loop {
        match reader
            .read_event()
            .map_err(|error| IntrospectionError::Xml(error.to_string()))?
        {
            Event::Start(element) => {
                open_element(&element, &reader, &mut frames, &root)?;
            }
            Event::Empty(element) => {
                open_element(&element, &reader, &mut frames, &root)?;
                close_element(element.name().as_ref(), &mut frames, &mut root)?;
            }
            Event::End(element) => {
                close_element(element.name().as_ref(), &mut frames, &mut root)?;
            }
            Event::Eof => break,
            _ => {}
        }
    }

    if !frames.is_empty() {
        return Err(IntrospectionError::UnclosedElements);
    }
    root.ok_or(IntrospectionError::MissingRootNode)
}

enum Frame {
    Node(Node),
    Interface(Interface),
    Method(Method),
    Signal(Signal),
    Property(Property),
    Argument(Argument),
    Annotation(Annotation),
    Ignored(Vec<u8>),
}

impl Frame {
    fn tag(&self) -> &[u8] {
        match self {
            Self::Node(_) => b"node",
            Self::Interface(_) => b"interface",
            Self::Method(_) => b"method",
            Self::Signal(_) => b"signal",
            Self::Property(_) => b"property",
            Self::Argument(_) => b"arg",
            Self::Annotation(_) => b"annotation",
            Self::Ignored(name) => name,
        }
    }
}

fn open_element(
    element: &BytesStart<'_>,
    reader: &Reader<&[u8]>,
    frames: &mut Vec<Frame>,
    root: &Option<Node>,
) -> Result<(), IntrospectionError> {
    let name = element.name();
    let tag = name.as_ref();
    if matches!(frames.last(), Some(Frame::Ignored(_))) {
        frames.push(Frame::Ignored(tag.to_vec()));
        return Ok(());
    }

    match tag {
        b"node" => {
            if frames.is_empty() {
                if root.is_some() {
                    return Err(IntrospectionError::UnexpectedStructure(
                        "introspection XML contains multiple root nodes".to_owned(),
                    ));
                }
            } else if !matches!(frames.last(), Some(Frame::Node(_))) {
                return Err(unexpected_parent("node"));
            }
            frames.push(Frame::Node(Node {
                name: attribute(element, reader, "name")?,
                interfaces: Vec::new(),
                child_nodes: Vec::new(),
                annotations: Vec::new(),
            }));
        }
        b"interface" => {
            require_parent(frames, "interface", |frame| matches!(frame, Frame::Node(_)))?;
            frames.push(Frame::Interface(Interface {
                name: required_attribute(element, reader, "interface", "name")?,
                methods: Vec::new(),
                signals: Vec::new(),
                properties: Vec::new(),
                annotations: Vec::new(),
            }));
        }
        b"method" => {
            require_parent(frames, "method", |frame| {
                matches!(frame, Frame::Interface(_))
            })?;
            frames.push(Frame::Method(Method {
                name: required_attribute(element, reader, "method", "name")?,
                arguments: Vec::new(),
                annotations: Vec::new(),
            }));
        }
        b"signal" => {
            require_parent(frames, "signal", |frame| {
                matches!(frame, Frame::Interface(_))
            })?;
            frames.push(Frame::Signal(Signal {
                name: required_attribute(element, reader, "signal", "name")?,
                arguments: Vec::new(),
                annotations: Vec::new(),
            }));
        }
        b"property" => {
            require_parent(frames, "property", |frame| {
                matches!(frame, Frame::Interface(_))
            })?;
            let signature = required_attribute(element, reader, "property", "type")?;
            let signature = TypeSignature::parse(&signature).map_err(|error| {
                IntrospectionError::InvalidSignature {
                    signature: signature.clone(),
                    reason: error.to_string(),
                }
            })?;
            let access = match required_attribute(element, reader, "property", "access")?.as_str() {
                "read" => PropertyAccess::Read,
                "write" => PropertyAccess::Write,
                "readwrite" => PropertyAccess::ReadWrite,
                value => {
                    return Err(IntrospectionError::InvalidAttribute {
                        element: "property",
                        attribute: "access",
                        value: value.to_owned(),
                    });
                }
            };
            frames.push(Frame::Property(Property {
                name: required_attribute(element, reader, "property", "name")?,
                signature,
                access,
                annotations: Vec::new(),
            }));
        }
        b"arg" => {
            let default_direction = match frames.last() {
                Some(Frame::Method(_)) => ArgumentDirection::In,
                Some(Frame::Signal(_)) => ArgumentDirection::Out,
                _ => return Err(unexpected_parent("arg")),
            };
            let signature = required_attribute(element, reader, "arg", "type")?;
            let signature = TypeSignature::parse(&signature).map_err(|error| {
                IntrospectionError::InvalidSignature {
                    signature: signature.clone(),
                    reason: error.to_string(),
                }
            })?;
            let direction = match attribute(element, reader, "direction")? {
                None if default_direction == ArgumentDirection::In => ArgumentDirection::In,
                None => ArgumentDirection::Out,
                Some(direction) if direction == "in" => ArgumentDirection::In,
                Some(direction) if direction == "out" => ArgumentDirection::Out,
                Some(value) => {
                    return Err(IntrospectionError::InvalidAttribute {
                        element: "arg",
                        attribute: "direction",
                        value,
                    });
                }
            };
            frames.push(Frame::Argument(Argument {
                name: attribute(element, reader, "name")?,
                signature,
                direction,
                annotations: Vec::new(),
            }));
        }
        b"annotation" => {
            if !frames.last().is_some_and(can_have_annotations) {
                return Err(unexpected_parent("annotation"));
            }
            frames.push(Frame::Annotation(Annotation {
                name: required_attribute(element, reader, "annotation", "name")?,
                value: required_attribute(element, reader, "annotation", "value")?,
            }));
        }
        _ => frames.push(Frame::Ignored(tag.to_vec())),
    }
    Ok(())
}

fn close_element(
    tag: &[u8],
    frames: &mut Vec<Frame>,
    root: &mut Option<Node>,
) -> Result<(), IntrospectionError> {
    let Some(frame) = frames.pop() else {
        return Err(IntrospectionError::UnexpectedStructure(format!(
            "unexpected closing element </{}>",
            String::from_utf8_lossy(tag)
        )));
    };
    if frame.tag() != tag {
        return Err(IntrospectionError::UnexpectedStructure(format!(
            "unexpected closing element </{}>",
            String::from_utf8_lossy(tag)
        )));
    }

    match frame {
        Frame::Node(node) => match frames.last_mut() {
            Some(Frame::Node(parent)) => parent.child_nodes.push(node),
            None if root.is_none() => *root = Some(node),
            None => {
                return Err(IntrospectionError::UnexpectedStructure(
                    "introspection XML contains multiple root nodes".to_owned(),
                ));
            }
            _ => return Err(unexpected_parent("node")),
        },
        Frame::Interface(interface) => match frames.last_mut() {
            Some(Frame::Node(node)) => node.interfaces.push(interface),
            _ => return Err(unexpected_parent("interface")),
        },
        Frame::Method(method) => match frames.last_mut() {
            Some(Frame::Interface(interface)) => interface.methods.push(method),
            _ => return Err(unexpected_parent("method")),
        },
        Frame::Signal(signal) => match frames.last_mut() {
            Some(Frame::Interface(interface)) => interface.signals.push(signal),
            _ => return Err(unexpected_parent("signal")),
        },
        Frame::Property(property) => match frames.last_mut() {
            Some(Frame::Interface(interface)) => interface.properties.push(property),
            _ => return Err(unexpected_parent("property")),
        },
        Frame::Argument(argument) => match frames.last_mut() {
            Some(Frame::Method(method)) => method.arguments.push(argument),
            Some(Frame::Signal(signal)) => signal.arguments.push(argument),
            _ => return Err(unexpected_parent("arg")),
        },
        Frame::Annotation(annotation) => match frames.last_mut() {
            Some(Frame::Node(node)) => node.annotations.push(annotation),
            Some(Frame::Interface(interface)) => interface.annotations.push(annotation),
            Some(Frame::Method(method)) => method.annotations.push(annotation),
            Some(Frame::Signal(signal)) => signal.annotations.push(annotation),
            Some(Frame::Property(property)) => property.annotations.push(annotation),
            Some(Frame::Argument(argument)) => argument.annotations.push(annotation),
            _ => return Err(unexpected_parent("annotation")),
        },
        Frame::Ignored(_) => {}
    }
    Ok(())
}

fn can_have_annotations(frame: &Frame) -> bool {
    matches!(
        frame,
        Frame::Node(_)
            | Frame::Interface(_)
            | Frame::Method(_)
            | Frame::Signal(_)
            | Frame::Property(_)
            | Frame::Argument(_)
    )
}

fn require_parent(
    frames: &[Frame],
    child: &str,
    predicate: impl FnOnce(&Frame) -> bool,
) -> Result<(), IntrospectionError> {
    if frames.last().is_some_and(predicate) {
        Ok(())
    } else {
        Err(unexpected_parent(child))
    }
}

fn unexpected_parent(child: &str) -> IntrospectionError {
    IntrospectionError::UnexpectedStructure(format!("<{child}> appears in an invalid location"))
}

fn required_attribute(
    element: &BytesStart<'_>,
    reader: &Reader<&[u8]>,
    element_name: &'static str,
    name: &'static str,
) -> Result<String, IntrospectionError> {
    attribute(element, reader, name)?.ok_or(IntrospectionError::MissingAttribute {
        element: element_name,
        attribute: name,
    })
}

fn attribute(
    element: &BytesStart<'_>,
    reader: &Reader<&[u8]>,
    name: &'static str,
) -> Result<Option<String>, IntrospectionError> {
    for attribute in element.attributes() {
        let attribute = attribute.map_err(|error| IntrospectionError::Xml(error.to_string()))?;
        if attribute.key.as_ref() == name.as_bytes() {
            return attribute
                .decode_and_unescape_value(reader.decoder())
                .map(|value| Some(value.into_owned()))
                .map_err(|error| IntrospectionError::Xml(error.to_string()));
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_multiple_interfaces_methods_signals_properties_and_annotations() {
        let introspection = parse(
            r#"<node name="/root">
                <interface name="org.example.Control">
                    <annotation name="org.example.Version" value="2"/>
                    <method name="Set">
                        <arg name="enabled" type="b"/>
                        <arg name="result" type="s" direction="out">
                            <annotation name="org.example.Description" value="status"/>
                        </arg>
                    </method>
                    <signal name="Changed"><arg name="count" type="u"/></signal>
                    <property name="Enabled" type="b" access="readwrite"/>
                </interface>
                <interface name="org.example.Diagnostics">
                    <method name="Ping"/>
                </interface>
                <node name="child"/>
            </node>"#,
        )
        .unwrap();

        assert_eq!(introspection.name.as_deref(), Some("/root"));
        assert_eq!(introspection.interfaces.len(), 2);
        assert_eq!(introspection.child_nodes[0].name.as_deref(), Some("child"));
        let control = &introspection.interfaces[0];
        assert_eq!(control.name, "org.example.Control");
        assert_eq!(control.methods[0].input_signature(), "b");
        assert_eq!(control.methods[0].output_signature(), "s");
        assert_eq!(
            control.methods[0].arguments[0].name.as_deref(),
            Some("enabled")
        );
        assert_eq!(control.signals[0].signature(), "u");
        assert_eq!(
            control.signals[0].arguments[0].direction,
            ArgumentDirection::Out
        );
        assert_eq!(control.properties[0].access, PropertyAccess::ReadWrite);
        assert_eq!(control.annotations[0].value, "2");
        assert_eq!(
            control.methods[0].arguments[1].annotations[0].name,
            "org.example.Description"
        );
        assert_eq!(introspection.interfaces[1].methods[0].input_signature(), "");
    }

    #[test]
    fn rejects_invalid_argument_types_and_directions() {
        let invalid_signature =
            parse(r#"<node><interface name="org.example.Test"><method name="Bad"><arg type="uu"/></method></interface></node>"#)
                .unwrap_err();
        assert!(matches!(
            invalid_signature,
            IntrospectionError::InvalidSignature { .. }
        ));

        let invalid_direction =
            parse(r#"<node><interface name="org.example.Test"><method name="Bad"><arg type="s" direction="sideways"/></method></interface></node>"#)
                .unwrap_err();
        assert!(matches!(
            invalid_direction,
            IntrospectionError::InvalidAttribute {
                attribute: "direction",
                ..
            }
        ));
    }

    #[test]
    fn validates_nested_and_dictionary_type_signatures() {
        assert_eq!(TypeSignature::parse("a{sv}").unwrap().as_str(), "a{sv}");
        assert_eq!(TypeSignature::parse("(uass)").unwrap().as_str(), "(uass)");
        assert!(TypeSignature::parse("uu").is_err());
        assert!(TypeSignature::parse("a{vv}").is_err());
        assert!(TypeSignature::parse("()").is_err());
    }
}
