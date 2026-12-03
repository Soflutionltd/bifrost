use bifrost_smtp::{
    Message,
    message::{MultiPart, SinglePart, header},
};

fn main() {
    // The html we want to send.
    let html = r#"<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Hello from Bifrost SMTP!</title>
</head>
<body>
    <div style="display: flex; flex-direction: column; align-items: center;">
        <h2 style="font-family: Arial, Helvetica, sans-serif;">Hello from Bifrost SMTP!</h2>
        <h4 style="font-family: Arial, Helvetica, sans-serif;">A mailer library for Rust</h4>
    </div>
</body>
</html>"#;

    // Build the message.
    let email = Message::builder()
        .from("NoBody <nobody@domain.tld>".parse().unwrap())
        .to("Hei <hei@domain.tld>".parse().unwrap())
        .subject("Hello from Bifrost SMTP!")
        .multipart(
            MultiPart::alternative() // This is composed of two parts.
                .singlepart(
                    SinglePart::builder()
                        .header(header::ContentType::TEXT_PLAIN)
                        .expect("constant header")
                        .body(String::from(
                            "Hello from Bifrost SMTP! A mailer library for Rust",
                        ))
                        .expect("text body"), // Every message should have a plain text fallback.
                )
                .singlepart(
                    SinglePart::builder()
                        .header(header::ContentType::TEXT_HTML)
                        .expect("constant header")
                        .body(String::from(html))
                        .expect("html body"),
                ),
        )
        .expect("failed to build email");

    let raw_message = email.formatted();
    println!("{}", String::from_utf8_lossy(&raw_message));
}
