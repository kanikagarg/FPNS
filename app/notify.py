import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
import os
from dotenv import load_dotenv
load_dotenv()
# Gmail SMTP server credentials
password = os.getenv("password")
sender_email = "reachkanikagarg@gmail.com"


def send_email(to, job_msg):
    """Send an email notification about job status."""
    global sender_email, password
    msg = MIMEMultipart()
    msg["From"] = sender_email
    msg["To"] = to
    msg["Subject"] = "Job status update"
    body = f"Hello!\n This is an email regarding the status of the job.\n"
    body +=job_msg+"\n Best regards,\nFPNS Team"

    msg.attach(MIMEText(body, "plain"))
    try:
        # Connect to SMTP server
        with smtplib.SMTP("smtp.gmail.com", 587) as server:
            server.starttls()
            server.login(sender_email, password)
            server.send_message(msg)
        print("Email sent successfully!")
    except Exception as e:
        print(f"Failed to send email: {e}")
