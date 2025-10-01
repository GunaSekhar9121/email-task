import os, base64
import pandas as pd
import boto3

import config
from Connection_sql import get_engine, create_engine

from google.oauth2.credentials import Credentials
from google_auth_oauthlib.flow import InstalledAppFlow
from googleapiclient.discovery import build


SCOPES = ["https://www.googleapis.com/auth/gmail.readonly"]

def gmail_service():
    if os.path.exists("token.json"):
        creds = Credentials.from_authorized_user_file("token.json",SCOPES)
    else:
        flow = InstalledAppFlow.from_client_secrets_file("/Users/gunasekharsiddabathuni/env/email/credentials.json", SCOPES)
        creds = flow.run_local_server(port=0)
        with open("token.json", "w") as f:
            f.write(creds.to_json())
    return build("gmail", "v1", credentials=creds)




def b64decode(s):  # Gmail base64 helper
    return base64.urlsafe_b64decode(s.encode("utf-8"))

s3 = boto3.client(
    "s3",
    aws_access_key_id=config.AWS_ACCESS_KEY_ID,
    aws_secret_access_key=config.AWS_SECRET_ACCESS_KEY,
    region_name=config.AWS_REGION
)


def upload_to_s3(bucket, email_id, filename, data_bytes):
    key = f"emails/{email_id}/{filename or 'attachment'}"
    s3.put_object(Bucket=bucket, Key=key, Body=data_bytes)
    return f"s3://{bucket}/{key}"

# ---------- 2) Pipeline ----------
def run(bucket_name):
    svc = gmail_service()

    # get last 3 messages
    ids = (svc.users().messages().list(userId="me", maxResults=3).execute()
           .get("messages", []))

    rows = []
    for m in ids:
        msg = svc.users().messages().get(userId="me", id=m["id"], format="full").execute()
        headers = {h["name"]: h["value"] for h in msg["payload"]["headers"]}

        sender   = headers.get("From")
        receiver = headers.get("To")
        cc       = headers.get("Cc")
        subject  = headers.get("Subject")
        body     = ""           
        urls     = []           

        payload = msg.get("payload", {})
        parts = payload.get("parts", [])
        for p in parts:
            mime = p.get("mimeType", "")
            b    = p.get("body", {})
            data = b.get("data")
            att_id = b.get("attachmentId")
            fname  = p.get("filename")

            if not body and data and "text/plain" in mime:
                body = b64decode(data).decode("utf-8", errors="ignore")

            if fname and att_id:
                att = svc.users().messages().attachments().get(
                    userId="me", messageId=m["id"], id=att_id
                ).execute()
                file_bytes = b64decode(att["data"])
                urls.append(upload_to_s3(bucket_name, m["id"], fname, file_bytes))
                if len(urls) == 2:  
                    break

        rows.append({
            "sender_name": sender,
            "receiver_name": receiver,
            "cc": cc,
            "subject": subject,
            "body": body,
            "attachment_1_url": urls[0] if len(urls) > 0 else None,
            "attachment_2_url": urls[1] if len(urls) > 1 else None
        })
        print(f" {subject}")
    df = pd.DataFrame(rows)
    eng = get_engine("emaildb")
    df.to_sql("email_communications", con=eng, if_exists="append", index=False)
    print(f"Inserted {len(df)} rows.")


if __name__ == "__main__":
    run(bucket_name="etl-pdf")  