import smtplib

from databricks.sdk.runtime import dbutils, spark
from pyspark import pipelines as dp

from transformations.transactions.notifications.email_sender import send_email
from transformations.transactions.notifications.notification_tracker import (
    ensure_notification_table,
    get_sent_alert_ids,
    update_notification_status,
)


def create_fraud_alert_email_body(alert_data):
    import html

    """Creates a customer-friendly HTML email for a fraud card alert."""

    customer_name = html.escape(str(alert_data["customer_name"]))
    alert_type = html.escape(str(alert_data["alert_type"]))
    risk_level = html.escape(str(alert_data["risk_level"]))
    transaction_id = html.escape(str(alert_data["transaction_id"]))
    card_number = html.escape(str(alert_data["card_number_masked"]))
    currency = html.escape(str(alert_data["currency"]))
    merchant = html.escape(str(alert_data["merchant_name"]))
    merchant_category = html.escape(str(alert_data["merchant_category"]))
    location = html.escape(
        f"{alert_data['transaction_city']}, {alert_data['transaction_country']}"
    )
    transaction_timestamp = html.escape(str(alert_data["transaction_timestamp"]))
    amount = f"{float(alert_data['amount']):,.2f}"

    risk_color = "#dc3545" if risk_level.lower() in ("high", "critical") else "#fd7e14"

    return f"""
    <html>
    <body style="
        margin: 0;
        padding: 20px;
        background-color: #f4f6f9;
        font-family: Arial, sans-serif;
        color: #333333;
    ">

        <div style="
            max-width: 600px;
            margin: auto;
            background-color: #ffffff;
            border-radius: 8px;
            overflow: hidden;
            border: 1px solid #e5e7eb;
        ">

            <!-- Header -->
            <div style="
                background-color: #dc3545;
                padding: 25px;
                text-align: center;
                color: white;
            ">
                <h2 style="margin: 0;">
                    🚨 Suspicious Transaction Detected
                </h2>
            </div>

            <!-- Main content -->
            <div style="padding: 25px;">

                <p>Dear {customer_name},</p>

                <p>
                    We detected a transaction on your card that requires
                    your attention.
                </p>

                <!-- Risk level -->
                <div style="
                    background-color: #fff3cd;
                    padding: 15px;
                    border-left: 4px solid {risk_color};
                    margin: 20px 0;
                ">
                    <strong>Alert type:</strong> {alert_type}<br>
                    <strong>Risk level:</strong>
                    <span style="
                        color: {risk_color};
                        font-weight: bold;
                    ">{risk_level}</span>
                </div>

                <!-- Transaction details -->
                <h3 style="color: #343a40;">
                    Transaction Details
                </h3>

                <table style="
                    width: 100%;
                    border-collapse: collapse;
                ">
                    <tr>
                        <td style="padding: 10px; border-bottom: 1px solid #eee;">
                            Transaction ID
                        </td>
                        <td style="padding: 10px; border-bottom: 1px solid #eee;">
                            <strong>{transaction_id}</strong>
                        </td>
                    </tr>

                    <tr>
                        <td style="padding: 10px; border-bottom: 1px solid #eee;">
                            Card
                        </td>
                        <td style="padding: 10px; border-bottom: 1px solid #eee;">
                            **** {card_number}
                        </td>
                    </tr>

                    <tr>
                        <td style="padding: 10px; border-bottom: 1px solid #eee;">
                            Amount
                        </td>
                        <td style="padding: 10px; border-bottom: 1px solid #eee;">
                            <strong>{currency} {amount}</strong>
                        </td>
                    </tr>

                    <tr>
                        <td style="padding: 10px; border-bottom: 1px solid #eee;">
                            Merchant
                        </td>
                        <td style="padding: 10px; border-bottom: 1px solid #eee;">
                            {merchant} ({merchant_category})
                        </td>
                    </tr>

                    <tr>
                        <td style="padding: 10px; border-bottom: 1px solid #eee;">
                            Location
                        </td>
                        <td style="padding: 10px; border-bottom: 1px solid #eee;">
                            {location}
                        </td>
                    </tr>

                    <tr>
                        <td style="padding: 10px; border-bottom: 1px solid #eee;">
                            Date
                        </td>
                        <td style="padding: 10px; border-bottom: 1px solid #eee;">
                            {transaction_timestamp}
                        </td>
                    </tr>
                </table>

                <!-- Customer action -->
                <div style="
                    background-color: #f8d7da;
                    padding: 20px;
                    margin-top: 25px;
                    border-radius: 5px;
                ">
                    <h3 style="color: #721c24; margin-top: 0;">
                        What should you do?
                    </h3>

                    <p>
                        <strong>If you recognize this transaction:</strong>
                        No further action may be necessary.
                    </p>

                    <p>
                        <strong>If you do not recognize this transaction:</strong>
                        Contact our fraud prevention team immediately
                        using the official contact details provided
                        by your bank.
                    </p>
                </div>

                <p style="margin-top: 25px;">
                    Your account security is important to us.
                    Please contact your bank if you have any concerns.
                </p>

            </div>

            <!-- Footer -->
            <div style="
                background-color: #f8f9fa;
                padding: 15px;
                text-align: center;
                font-size: 12px;
                color: #6c757d;
            ">
                This is an automated security notification from FinStream.
                <br>
                Please do not share your card details or security codes.
            </div>

        </div>

    </body>
    </html>
    """


# Get configuration outside the foreach_batch_sink for serialization
EMAIL_FROM = "othnielatse1812@gmail.com"
try:
    APP_PASSWORD = dbutils.secrets.get("finstream-scope", "gmail_api_key")
except (KeyError, RuntimeError) as e:
    print(f"❌ Failed to retrieve Gmail API key from secrets: {e}")
    APP_PASSWORD = None


@dp.foreach_batch_sink(name="fraud_email_notifier_sink")
def send_fraud_alert_emails(df, batch_id):
    """ForEachBatch sink that sends idempotent fraud card email alerts."""

    if APP_PASSWORD is None:
        print(f"❌ Batch {batch_id}: Gmail API key not available.")
        return

    catalog = spark.conf.get("finstream.catalog")
    table_name = ensure_notification_table(catalog)

    rows = df.collect()
    print(f"🚨 Batch {batch_id}: Processing {len(rows)} fraud alert(s)...")

    if not rows:
        return

    alert_ids = [row.alert_id for row in rows]
    protected_alert_ids = get_sent_alert_ids(table_name, alert_ids)

    success_count = 0
    failure_count = 0
    skipped_count = 0

    for row in rows:
        if row.alert_id in protected_alert_ids:
            skipped_count += 1
            print(
                f"⏭️ Alert {row.alert_id} already sent or recently in progress. Skipping."
            )
            continue

        attempt_timestamp = spark.sql("SELECT current_timestamp() AS ts").first().ts

        try:
            card_number_masked = (
                str(row.card_number_masked)[-4:] if row.card_number_masked else "****"
            )

            alert_data = {
                "alert_type": row.alert_type,
                "risk_level": row.risk_level,
                "customer_name": row.customer_name,
                "transaction_id": row.transaction_id,
                "card_number_masked": card_number_masked,
                "amount": float(row.amount),
                "currency": row.currency,
                "merchant_name": row.merchant_name,
                "merchant_category": row.merchant_category,
                "transaction_city": row.transaction_city or "Unknown",
                "transaction_country": row.transaction_country or "Unknown",
                "transaction_timestamp": str(row.transaction_timestamp),
            }

            subject = f"🚨 FRAUD ALERT - {alert_data['risk_level']} Risk"
            body = create_fraud_alert_email_body(alert_data)

            update_notification_status(
                table_name,
                [
                    {
                        "alert_id": row.alert_id,
                        "alert_type": "FRAUD_CARD",
                        "customer_email": row.customer_email,
                        "status": "IN_PROGRESS",
                        "attempt_count": 1,
                        "sent_at": None,
                        "last_attempt_at": attempt_timestamp,
                        "error_message": None,
                        "updated_at": attempt_timestamp,
                    }
                ],
                new_attempt=True,
            )

            send_email(row.customer_email, subject, body, EMAIL_FROM, APP_PASSWORD)

            success_timestamp = spark.sql("SELECT current_timestamp() AS ts").first().ts

            update_notification_status(
                table_name,
                [
                    {
                        "alert_id": row.alert_id,
                        "alert_type": "FRAUD_CARD",
                        "customer_email": row.customer_email,
                        "status": "SENT",
                        "attempt_count": 1,
                        "sent_at": success_timestamp,
                        "last_attempt_at": attempt_timestamp,
                        "error_message": None,
                        "updated_at": success_timestamp,
                    }
                ],
            )

            success_count += 1
            print(f"  ✅ Email sent for alert {row.alert_id}")

        except (
            AttributeError,
            KeyError,
            TypeError,
            ValueError,
            smtplib.SMTPException,
        ) as e:
            failure_count += 1

            failure_timestamp = spark.sql("SELECT current_timestamp() AS ts").first().ts

            update_notification_status(
                table_name,
                [
                    {
                        "alert_id": row.alert_id,
                        "alert_type": "FRAUD_CARD",
                        "customer_email": row.customer_email,
                        "status": "FAILED",
                        "attempt_count": 1,
                        "sent_at": None,
                        "last_attempt_at": attempt_timestamp,
                        "error_message": str(e)[:1000],
                        "updated_at": failure_timestamp,
                    }
                ],
            )

            print(f"  ❌ Error processing alert {row.alert_id}: {e}")

    print(
        f"📊 Batch {batch_id} complete: "
        f"{success_count} sent, {failure_count} failed, "
        f"{skipped_count} skipped"
    )


@dp.append_flow(target="fraud_email_notifier_sink")
def fraud_card_alert_stream():
    """Streaming flow that reads fraud card alerts."""

    CATALOG = spark.conf.get("finstream.catalog")
    return spark.readStream.table(f"{CATALOG}.gold.fraud_watchlist_alert")
