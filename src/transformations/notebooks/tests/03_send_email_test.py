# Databricks notebook source
# Databricks notebook source
# DBTITLE 1,Create test email body
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText

body = """
<html>
<body>

<h2>Test Email from Databricks</h2>

<p>This is a test email sent from Databricks notebook.</p>

<p>If you receive this, the email configuration is working correctly.</p>

<br>

<p>
Thanks<br>
<b>FinGuard Support Team</b>
</p>

</body>
</html>
"""

print(body)

# COMMAND ----------

# COMMAND ----------

# DBTITLE 1,Create test subject
subject = "Test Email from Databricks"

print(subject)


# COMMAND ----------

# COMMAND ----------

gmail_api_key = dbutils.secrets.get(scope="finstream-scope", key="gmail_api_key")

# COMMAND ----------

# COMMAND ----------

# gmail_api_key = 'vzpn eeql zjyx qnou'
print(gmail_api_key)

# COMMAND ----------

# Gmail account
EMAIL = "othnielatse1812@gmail.com"
APP_PASSWORD = gmail_api_key

# Receiver
to_email = "othnielatse1812@gmail.com"

# Create message
msg = MIMEMultipart()
msg["From"] = EMAIL
msg["To"] = to_email
msg["Subject"] = subject

msg.attach(MIMEText(body, "html"))

try:
    with smtplib.SMTP("smtp.gmail.com", 587) as server:
        server.starttls()
        server.login(EMAIL, APP_PASSWORD)
        server.send_message(msg)

    print("✅ Email sent successfully!")

except smtplib.SMTPException as e:
    print("❌ Error sending email:", e)
