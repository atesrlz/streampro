# Last Watched Video API

## Purpose

This API updates the most recently watched video for a user.

The StreamPro processing pipeline identifies the latest watched video per user and sends the information to an external service responsible for maintaining user viewing state.

---

## Endpoint

POST /users/last-watched

### Example URL

https://api.example.com/users/last-watched

---

## Authentication

Bearer Token

### Example

Authorization: Bearer <token>

---

## Request Headers

| Header | Value |
|----------|----------|
| Content-Type | application/json |
| Authorization | Bearer <token> |

---

## Request Payload

```json
{
  "userId": "user_001",
  "lastWatchedVideoId": "video_123"
}
