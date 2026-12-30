# Databricks notebook source
# MAGIC %md
# MAGIC # FinStream - Test d'envoi d'e-mail depuis Databricks
# MAGIC
# MAGIC Ce notebook teste la connexion SMTP Gmail et l'envoi d'un e-mail
# MAGIC avec des données entièrement fictives.
# MAGIC
# MAGIC Protocole testé : SMTP SSL - Port 465.

# COMMAND ----------

# DBTITLE 1,Imports
import smtplib
import ssl
from datetime import datetime, timezone
from email.message import EmailMessage

# COMMAND ----------

# DBTITLE 2,Configuration Gmail

EMAIL_FROM = "othnielatse1812@gmail.com"

# Adresse de réception du test
EMAIL_TO = "othnielatse1812@gmail.com"

# Récupération sécurisée du secret Databricks
APP_PASSWORD = dbutils.secrets.get(scope="finstream-scope", key="gmail_api_key")

print("✅ Configuration Gmail chargée.")
print(f"Expéditeur : {EMAIL_FROM}")
print(f"Destinataire : {EMAIL_TO}")

# COMMAND ----------

# DBTITLE 3,Données fictives de test

test_alert = {
    "alert_id": "ALERT-TEST-0001",
    "customer_id": "CUST-TEST-001",
    "customer_name": "Jean Dupont",
    "card_number_masked": "************1234",
    "amount": 1250.75,
    "currency": "EUR",
    "merchant_name": "Test Electronics Store",
    "merchant_category": "ELECTRONICS",
    "transaction_city": "Paris",
    "transaction_country": "France",
    "risk_level": "HIGH",
    "watchlist_id": "WL-TEST-001",
    "reason_description": "Suspicious card activity detected during testing.",
    "alert_timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
}

print("✅ Données fictives générées.")

# COMMAND ----------

# DBTITLE 4,Construction du message

subject = f"[TEST] FinGuard - Fraud Alert {test_alert['alert_id']}"

body = f"""
<html>
<body style="font-family: Arial, sans-serif; color: #333;">

    <h2 style="color: #c0392b;">
        🚨 FinGuard - Fraud Alert (TEST)
    </h2>

    <p>
        This is a <b>test email</b> sent from a Databricks notebook.
        All information below is fictional.
    </p>

    <h3>Alert Information</h3>

    <table border="1" cellpadding="8" cellspacing="0"
           style="border-collapse: collapse;">

        <tr><td><b>Alert ID</b></td>
            <td>{test_alert["alert_id"]}</td></tr>

        <tr><td><b>Customer ID</b></td>
            <td>{test_alert["customer_id"]}</td></tr>

        <tr><td><b>Customer Name</b></td>
            <td>{test_alert["customer_name"]}</td></tr>

        <tr><td><b>Card Number</b></td>
            <td>{test_alert["card_number_masked"]}</td></tr>

        <tr><td><b>Amount</b></td>
            <td>{test_alert["amount"]} {test_alert["currency"]}</td></tr>

        <tr><td><b>Merchant</b></td>
            <td>{test_alert["merchant_name"]}</td></tr>

        <tr><td><b>Category</b></td>
            <td>{test_alert["merchant_category"]}</td></tr>

        <tr><td><b>Location</b></td>
            <td>{test_alert["transaction_city"]},
                {test_alert["transaction_country"]}</td></tr>

        <tr><td><b>Risk Level</b></td>
            <td>{test_alert["risk_level"]}</td></tr>

        <tr><td><b>Watchlist ID</b></td>
            <td>{test_alert["watchlist_id"]}</td></tr>

        <tr><td><b>Reason</b></td>
            <td>{test_alert["reason_description"]}</td></tr>

        <tr><td><b>Timestamp</b></td>
            <td>{test_alert["alert_timestamp"]}</td></tr>

    </table>

    <br>

    <p>
        If you receive this email, SMTP connectivity and email delivery
        from Databricks are working correctly.
    </p>

    <p>
        Thanks,<br>
        <b>FinGuard Support Team</b>
    </p>

    <hr>

    <small>
        Automated test notification - No real customer or transaction data.
    </small>

</body>
</html>
"""

msg = EmailMessage()
msg["From"] = EMAIL_FROM
msg["To"] = EMAIL_TO
msg["Subject"] = subject
msg.set_content(
    "FinGuard test email. Please view this message in an HTML-compatible client."
)
msg.add_alternative(body, subtype="html")

print("✅ E-mail construit.")
print(f"Objet : {subject}")

# COMMAND ----------

# DBTITLE 5,Test de connexion et envoi SMTP SSL

try:
    print("SMTP SSL: Connecting to smtp.gmail.com:465...")

    context = ssl.create_default_context()

    with smtplib.SMTP_SSL("smtp.gmail.com", 465, timeout=30, context=context) as server:
        print("✅ SMTP SSL: Connected")

        print("SMTP SSL: Authenticating...")
        server.login(EMAIL_FROM, APP_PASSWORD)

        print("✅ SMTP SSL: Authentication successful")

        print("SMTP SSL: Sending email...")
        server.send_message(msg)

        print("✅ SMTP SSL: Email sent successfully!")

except smtplib.SMTPAuthenticationError as e:
    print("❌ Gmail authentication failed.")
    print(f"SMTP code: {e.smtp_code}")
    print(f"SMTP response: {e.smtp_error}")

except smtplib.SMTPServerDisconnected as e:
    print("❌ Gmail unexpectedly closed the connection.")
    print(f"Details: {e}")

except (smtplib.SMTPException, OSError, TimeoutError) as e:
    print(f"❌ SMTP error: {type(e).__name__}: {e}")


# COMMAND ----------

# DBTITLE 6,Test terminé

print("======================================")
print("       FINGUARD SMTP TEST")
print("======================================")
print("SMTP Server : smtp.gmail.com")
print("SMTP Port   : 465")
print("Protocol    : SMTP SSL")
print(f"From        : {EMAIL_FROM}")
print(f"To          : {EMAIL_TO}")
print("======================================")
