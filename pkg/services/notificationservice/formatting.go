// SPDX-FileCopyrightText: 2024 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package notificationservice

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/greenbone/opensight-golang-libraries/pkg/notifications"
	"github.com/greenbone/opensight-notification-service/pkg/models"
)

// multipleNewlinesRegex matches 2 or more consecutive newlines
var multipleNewlinesRegex = regexp.MustCompile(`\n{2,}`)

func createSubject(notification models.Notification) string {
	var icon string
	switch notification.Level {
	case notifications.LevelUrgent, notifications.LevelError:
		icon = "🔴"
	case notifications.LevelWarning:
		icon = "🟡"
	case notifications.LevelInfo:
		icon = "🔵"
	}

	subject := fmt.Sprintf("%s [%s]", notification.Title, notification.Origin)
	if icon != "" {
		subject = fmt.Sprintf("%s %s", icon, subject)
	}

	return subject
}

// convertToMarkDownMessage formats subject and body into valid markdown
// which is displayed well for both mattermost and teams
func convertToMarkDownMessage(subject, body string) string {
	const escapedNewlinePlaceholder = "\x00ESCAPED_NEWLINE\x00"
	const consecutiveNewlinesPlaceholder = "\x00CONSECUTIVE_NEWLINES\x00"

	// Temporarily replace escaped newlines (\\n) with a placeholder
	body = strings.ReplaceAll(body, `\\n`, escapedNewlinePlaceholder)
	// Convert unescaped literal \n strings to actual newlines
	body = strings.ReplaceAll(body, `\n`, "\n")
	// Protect all sequences of 2+ consecutive newlines by replacing each with a placeholder
	body = multipleNewlinesRegex.ReplaceAllStringFunc(body, func(match string) string {
		return strings.Repeat(consecutiveNewlinesPlaceholder, len(match))
	})
	// Now all remaining single newlines become double newlines
	body = strings.ReplaceAll(body, "\n", "\n\n")
	// Restore consecutive newlines (each placeholder back to a newline)
	body = strings.ReplaceAll(body, consecutiveNewlinesPlaceholder, "\n")
	// Restore escaped newlines as literal \n text
	body = strings.ReplaceAll(body, escapedNewlinePlaceholder, `\n`)

	markdownMessage := fmt.Sprintf("**%s**\n\n%s", subject, body)

	return markdownMessage
}
