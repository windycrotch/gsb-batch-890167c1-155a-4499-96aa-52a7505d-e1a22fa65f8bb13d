package apiutil

import (
	"encoding/base64"
	"encoding/json"
	"fmt"

	"github.com/aws/aws-lambda-go/events"
)

// Response is returned from lambda proxy integration
type Response events.APIGatewayProxyResponse

// ErrorBody represents an error used in response body
type ErrorBody struct {
	Message string `json:"message"`
}

// BusinessErrorBody is the structured error returned by the send chain. The
// stable Code lets clients branch on the outcome; Retryable explicitly tells
// them whether repeating the request is safe. In particular
// SENT_BUT_NOT_PERSISTED carries retryable=false so a client never auto-resends
// an email that may already have been delivered.
type BusinessErrorBody struct {
	Message   string `json:"message"`
	Code      string `json:"code"`
	Retryable bool   `json:"retryable"`
	MessageID string `json:"messageID,omitempty"`
}

// NewBusinessErrorResponse returns a structured business error response.
func NewBusinessErrorResponse(statusCode int, code, message string, retryable bool, messageID string) Response {
	body, err := json.Marshal(BusinessErrorBody{
		Message:   message,
		Code:      code,
		Retryable: retryable,
		MessageID: messageID,
	})
	if err != nil {
		return NewErrorResponse(500, "Internal Server Error")
	}

	return Response{
		StatusCode:      statusCode,
		IsBase64Encoded: false,
		Body:            string(body),
		Headers: map[string]string{
			"Content-Type": "application/json",
		},
	}
}

// NewBinaryResponse returns a binary response.
// If filename is not empty, it will be used as the filename in the Content-Disposition header.
func NewBinaryResponse(code int, content []byte, contentType, disposition, filename string) Response {
	body := base64.StdEncoding.EncodeToString(content)

	contentDisposition := disposition
	if filename != "" {
		contentDisposition += fmt.Sprintf("; filename=\"%s\"", filename)
	}
	return Response{
		StatusCode:      code,
		IsBase64Encoded: true,
		Body:            body,
		Headers: map[string]string{
			"Content-Type":        contentType,
			"Content-Disposition": contentDisposition,
		},
	}
}

// NewSuccessJSONResponse returns a successful response
func NewSuccessJSONResponse(body string) Response {
	return Response{
		StatusCode:      200,
		IsBase64Encoded: false,
		Body:            body,
		Headers: map[string]string{
			"Content-Type": "application/json",
		},
	}
}

// NewErrorResponse returns an error response
func NewErrorResponse(code int, message string) Response {
	body, err := json.Marshal(ErrorBody{
		Message: message,
	})

	if err != nil {
		return NewErrorResponse(500, "Internal Server Error")
	}

	return Response{
		StatusCode:      code,
		IsBase64Encoded: false,
		Body:            string(body),
		Headers: map[string]string{
			"Content-Type": "application/json",
		},
	}
}
