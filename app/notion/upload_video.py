# /// script
# requires-python = ">=3.11"
# dependencies = ["requests>=2.32.4,<3"]
# ///

from __future__ import annotations

import argparse
import mimetypes
import os
from pathlib import Path
from urllib.parse import urlsplit

import requests

PART_BYTES = 10 * 1024 * 1024
SINGLE_PART_BYTES = 20 * 1024 * 1024


def upload_video(
    session: requests.Session,
    base_url: str,
    path: Path,
    page_id: str,
    connection: str,
    instance: str,
) -> str:
    base_url = base_url.rstrip("/")
    selectors = {"_connection": connection, "_instance": instance}

    def invoke(operation: str, params: dict) -> dict:
        response = session.post(
            f"{base_url}/api/v1/notion/{operation}",
            params=selectors,
            json=params,
            timeout=120,
            allow_redirects=False,
        )
        if not 200 <= response.status_code < 300:
            raise RuntimeError(f"{operation} failed with HTTP {response.status_code}")
        return response.json()

    with path.open("rb") as video:
        size = os.fstat(video.fileno()).st_size
        if size <= 0:
            raise ValueError("video file is empty")
        content_type = mimetypes.guess_type(path.name)[0] or ""
        if not content_type.startswith("video/"):
            raise ValueError("file must have a video extension")
        multipart = size > SINGLE_PART_BYTES
        creation = {
            "mode": "multi_part" if multipart else "single_part",
            "filename": path.name,
            "content_type": content_type,
        }
        if multipart:
            creation["number_of_parts"] = (size + PART_BYTES - 1) // PART_BYTES
        upload = invoke("fileUploads.create", creation)
        upload_id = upload["id"]
        part_number = 0
        while data := video.read(PART_BYTES if multipart else SINGLE_PART_BYTES):
            part_number += 1
            fields = {"file_upload_id": upload_id}
            if multipart:
                fields["part_number"] = str(part_number)
            response = session.post(
                f"{base_url}/api/v1/notion/fileUploads.send",
                params=selectors,
                data=fields,
                files={"file": (path.name, data, content_type)},
                timeout=120,
                allow_redirects=False,
            )
            if not 200 <= response.status_code < 300:
                raise RuntimeError(
                    f"fileUploads.send failed with HTTP {response.status_code}"
                )
            upload = response.json()
        if multipart:
            upload = invoke("fileUploads.complete", {"file_upload_id": upload_id})
        if upload.get("status") != "uploaded":
            raise RuntimeError(
                "upload has not reached uploaded status; video was not attached"
            )
        invoke(
            "blocks.children.append",
            {
                "block_id": page_id,
                "children": [
                    {
                        "object": "block",
                        "type": "video",
                        "video": {
                            "type": "file_upload",
                            "file_upload": {"id": upload_id},
                        },
                    }
                ],
            },
        )
    return upload_id


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Upload a local video to a Notion page through Gestalt."
    )
    parser.add_argument("video", type=Path)
    parser.add_argument(
        "--base-url", required=True, help="HTTPS URL of your Gestalt server"
    )
    parser.add_argument("--page-id", required=True)
    parser.add_argument(
        "--connection", default="OAuth", choices=["OAuth", "ApiKey", "PAT"]
    )
    parser.add_argument("--instance", default="default")
    args = parser.parse_args()
    url = urlsplit(args.base_url)
    if (
        url.scheme != "https"
        or not url.netloc
        or url.username
        or url.password
        or url.query
        or url.fragment
    ):
        parser.error(
            "--base-url must be an HTTPS server URL without credentials, query, or fragment"
        )
    token = os.environ.get("GESTALT_API_KEY")
    if not token:
        parser.error("set GESTALT_API_KEY to your Gestalt API key")
    with requests.Session() as session:
        session.headers["Authorization"] = f"Bearer {token}"
        upload_id = upload_video(
            session,
            args.base_url,
            args.video,
            args.page_id,
            args.connection,
            args.instance,
        )
    print(f"Uploaded and attached video: {upload_id}")


if __name__ == "__main__":
    main()
