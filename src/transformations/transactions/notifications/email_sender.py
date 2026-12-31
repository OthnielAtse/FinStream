import smtplib
import ssl
from email.message import EmailMessage


def send_email(to_email, subject, body, from_email, app_password):
    """Send an HTML email using Gmail SMTP over SSL."""

    msg = EmailMessage()
    msg["From"] = from_email
    msg["To"] = to_email
    msg["Subject"] = subject

    # Plain-text fallback
    msg.set_content(
        "This email contains an HTML notification. "
        "Please use an HTML-compatible email client."
    )

    # HTML version
    msg.add_alternative(body, subtype="html")

    context = ssl.create_default_context()

    try:
        with smtplib.SMTP_SSL(
            "smtp.gmail.com",
            465,
            timeout=30,
            context=context,
        ) as server:
            server.login(from_email, app_password)
            server.send_message(msg)

    except Exception as e:
        print(f"SMTP ERROR: {type(e).__name__}: {e}")
        raise
