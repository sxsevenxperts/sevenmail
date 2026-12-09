// core/internal/service/batch_mail/api_mail_send.go
package batch_mail

import (
	"billionmail-core/internal/model/entity"
	"billionmail-core/internal/service/domains"
	"billionmail-core/internal/service/mail_service"
	"billionmail-core/internal/service/maillog_stat"
	"billionmail-core/internal/service/public"
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/gogf/gf/v2/frame/g"
)

const (
	StatusPending = 0
	// StatusProcessing is claimed atomically before the SMTP attempt. A stale
	// row must be reconciled manually; automatically returning it to pending
	// could duplicate a message accepted by the SMTP server before a crash.
	StatusProcessing = 1
	StatusSuccess    = 2
	StatusFailed     = 3

	BatchSize    = 1000 // Number of items to process per batch
	WorkerCount  = 20   // Number of worker goroutines
	QueryTimeout = 15   // Query timeout duration (seconds)
	SendTimeout  = 15   // Send timeout duration (seconds)
	LockKey      = "api_mail_queue_lock"
	LockTimeout  = 60 * 2 // Lock timeout duration (seconds)
)

type ApiMailLog struct {
	Id        int64
	ApiId     int
	GroupId   int
	Recipient string
	Addresser string
	MessageId string
	Attribs   map[string]string `json:"attribs"`
}

// Cache data structure
type CacheData struct {
	ApiTemplates   map[int]entity.ApiTemplates
	EmailTemplates map[int]entity.EmailTemplate
	Contacts       map[string]entity.Contact
}

// Worker pool structure
type WorkerPool struct {
	workers int
	jobs    chan ApiMailLog
	wg      sync.WaitGroup
	cache   *CacheData
	//rateLimiter <-chan time.Time
}

// Create a new worker pool
//func NewWorkerPool(workers int, cache *CacheData, ratePerMinute int) *WorkerPool {
//	//interval := time.Minute / time.Duration(ratePerMinute)
//	return &WorkerPool{
//		workers: workers,
//		jobs:    make(chan ApiMailLog, BatchSize),
//		cache:   cache,
//		//rateLimiter: time.Tick(interval), // The interval between each email
//	}
//}

// Start the worker pool
func (p *WorkerPool) Start(ctx context.Context) {
	for i := 0; i < p.workers; i++ {
		p.wg.Add(1)
		go p.worker(ctx)
	}
}

// Worker goroutine
func (p *WorkerPool) worker(ctx context.Context) {
	defer p.wg.Done()

	for {
		select {
		case <-ctx.Done():
			return
		case log, ok := <-p.jobs:
			if !ok {
				return
			}
			p.processMail(ctx, log)
		}
	}
}

// Process a single email
func (p *WorkerPool) processMail(ctx context.Context, log ApiMailLog) {
	ctx, cancel := context.WithTimeout(ctx, SendTimeout*time.Second)
	defer cancel()

	// Get data from cache, if not exist, fetch from database
	apiTemplate, ok := p.cache.ApiTemplates[log.ApiId]
	if !ok {
		err := g.DB().Model("api_templates").
			Where("id", log.ApiId).
			Ctx(ctx).
			Scan(&apiTemplate)
		if err != nil {
			updateLogStatus(ctx, log.Id, StatusFailed, fmt.Sprintf("Failed to get API template: %v", err))
			return
		}
	}

	emailTemplate, ok := p.cache.EmailTemplates[apiTemplate.TemplateId]
	if !ok {
		err := g.DB().Model("email_templates").
			Where("id", apiTemplate.TemplateId).
			Ctx(ctx).
			Scan(&emailTemplate)
		if err != nil {
			updateLogStatus(ctx, log.Id, StatusFailed, fmt.Sprintf("Failed to get email template: %v", err))
			return
		}
	}

	contact, err := loadAllowedApiRecipient(ctx, log)
	if err != nil {
		updateLogStatus(ctx, log.Id, StatusFailed, err.Error())
		return
	}

	// Process email content and subject
	content, subject := processMailContentAndSubject(ctx, emailTemplate.Content, apiTemplate.Subject, &apiTemplate, contact, log)

	// Send email
	err = sendApiMail(ctx, &apiTemplate, subject, content, log)
	if err != nil {
		updateLogStatus(ctx, log.Id, StatusFailed, fmt.Sprintf("Failed to send email: %v", err))
		return
	}

	updateLogStatus(ctx, log.Id, StatusSuccess, "")
}

// Queue processing with distributed lock
func ProcessApiMailQueueWithLock(ctx context.Context) {
	// Attempt to acquire the distributed lock
	err := g.Redis().SetEX(ctx, LockKey, "1", LockTimeout)
	if err != nil {
		g.Log().Error(ctx, "Failed to acquire lock:", err)
		return
	}
	//if !locked {
	//	g.Log().Warning(ctx, "Another instance is processing the mail queue")
	//	return
	//}

	// // Set expiration time
	// g.Redis().Expire(ctx, LockKey, int64(LockTimeout))

	// defer func() {
	// 	g.Redis().Del(ctx, LockKey)
	// }()

	// Start the goroutine for lease renewal
	stopRenew := make(chan struct{})
	go func() {
		ticker := time.NewTicker(60 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				// Renewal lock
				g.Redis().Expire(ctx, LockKey, int64(LockTimeout))
			case <-stopRenew:
				return
			}
		}
	}()

	defer func() {
		close(stopRenew)
		g.Redis().Del(ctx, LockKey)
	}()

	// Process the email queue
	ProcessApiMailQueue(ctx)
}

// Batch process emails
func ProcessApiMailQueue(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, QueryTimeout*time.Second)
	defer cancel()

	// Process all pending emails in batches
	lastMaxId := int64(0)
	for {
		// Get a batch of pending emails
		var mailLogs []ApiMailLog
		err := g.DB().Model("api_mail_logs").
			Where("status = ?", StatusPending).
			Where("id > ?", lastMaxId).
			Order("id ASC").
			Limit(BatchSize).
			Ctx(ctx).
			Scan(&mailLogs)

		if err != nil || len(mailLogs) == 0 {
			break
		}

		// Redis's current SetEX lock is not an atomic lock acquisition. Claim
		// each row with a compare-and-set so concurrent replicas cannot send the
		// same queued message. A claim is intentionally not auto-retried after a
		// crash because SMTP delivery may already have happened.
		claimedLogs := make([]ApiMailLog, 0, len(mailLogs))
		batchLastMaxId := mailLogs[len(mailLogs)-1].Id
		batchMayHaveMore := len(mailLogs) == BatchSize
		for _, log := range mailLogs {
			result, claimErr := g.DB().Model("api_mail_logs").Ctx(ctx).
				Where("id", log.Id).Where("status", StatusPending).
				Update(g.Map{"status": StatusProcessing, "send_time": time.Now().Unix()})
			if claimErr != nil {
				g.Log().Errorf(ctx, "Failed to claim API mail log %d: %v", log.Id, claimErr)
				continue
			}
			claimed, rowsErr := result.RowsAffected()
			if rowsErr != nil {
				g.Log().Errorf(ctx, "Failed to verify API mail log claim %d: %v", log.Id, rowsErr)
				continue
			}
			if claimed == 1 {
				claimedLogs = append(claimedLogs, log)
			}
		}
		mailLogs = claimedLogs
		if len(mailLogs) == 0 {
			lastMaxId = batchLastMaxId
			continue
		}

		// Group by sender
		addresserMap := make(map[string][]ApiMailLog)
		for _, log := range mailLogs {
			addresserMap[log.Addresser] = append(addresserMap[log.Addresser], log)
		}

		// Preload data
		cache, err := preloadData(ctx, mailLogs)
		if err != nil {
			g.Log().Error(ctx, "Failed to preload data:", err)
			break
		}

		var wg sync.WaitGroup
		maxSenderGoroutinesPerAddresser := 5
		for addresser, logs := range addresserMap {
			wg.Add(1)
			go func(addresser string, logs []ApiMailLog) {
				defer wg.Done()

				// 1. Create N senders
				senders := make([]*mail_service.EmailSender, maxSenderGoroutinesPerAddresser)
				for i := 0; i < maxSenderGoroutinesPerAddresser; i++ {
					sender, err := mail_service.NewEmailSenderWithLocal(addresser)
					if err != nil {
						g.Log().Errorf(ctx, "Failed to create sender for %s: %v", addresser, err)
						for _, log := range logs {
							updateLogStatus(ctx, log.Id, StatusFailed, "Failed to create sender: "+err.Error())
						}
						return
					}
					senders[i] = sender
				}

				// 2. Divided into N parts
				batchSize := (len(logs) + maxSenderGoroutinesPerAddresser - 1) / maxSenderGoroutinesPerAddresser
				var innerWg sync.WaitGroup
				for i := 0; i < maxSenderGoroutinesPerAddresser; i++ {
					start := i * batchSize
					end := start + batchSize
					if start >= len(logs) {
						break
					}
					if end > len(logs) {
						end = len(logs)
					}
					batch := logs[start:end]
					sender := senders[i]
					innerWg.Add(1)
					go func(batch []ApiMailLog, sender *mail_service.EmailSender) {
						defer innerWg.Done()
						for _, log := range batch {
							apiTemplate, ok := cache.ApiTemplates[log.ApiId]
							if !ok {
								err := g.DB().Model("api_templates").Where("id", log.ApiId).Ctx(ctx).Scan(&apiTemplate)
								if err != nil {
									updateLogStatus(ctx, log.Id, StatusFailed, "Failed to get API template: "+err.Error())
									continue
								}
							}
							emailTemplate, ok := cache.EmailTemplates[apiTemplate.TemplateId]
							if !ok {
								err := g.DB().Model("email_templates").Where("id", apiTemplate.TemplateId).Ctx(ctx).Scan(&emailTemplate)
								if err != nil {
									updateLogStatus(ctx, log.Id, StatusFailed, "Failed to get email template: "+err.Error())
									continue
								}
							}
							contact, err := loadAllowedApiRecipient(ctx, log)
							if err != nil {
								updateLogStatus(ctx, log.Id, StatusFailed, err.Error())
								continue
							}
							content, subject := processMailContentAndSubject(ctx, emailTemplate.Content, apiTemplate.Subject, &apiTemplate, contact, log)
							err = sendApiMailWithSender(ctx, &apiTemplate, subject, content, log, sender)
							if err != nil {
								updateLogStatus(ctx, log.Id, StatusFailed, "Failed to send email: "+err.Error())
								continue
							}
							updateLogStatus(ctx, log.Id, StatusSuccess, "")
						}
					}(batch, sender)
				}
				innerWg.Wait()

				// 3. Disable all senders
				for _, sender := range senders {
					if sender != nil {
						sender.Close()
					}
				}
			}(addresser, logs)
		}
		wg.Wait()

		// lastMaxId = mailLogs[len(mailLogs)-1].Id
		if len(mailLogs) > 0 {
			lastMaxId = batchLastMaxId
		}
		// offset += len(mailLogs)
		if !batchMayHaveMore {
			break
		}
	}
}

// Use the sender that has been created
func sendApiMailWithSender(ctx context.Context, apiTemplate *entity.ApiTemplates, subject string, content string, log ApiMailLog, sender *mail_service.EmailSender) error {
	// generate message ID
	messageId := "<" + log.MessageId + ">"
	baseURL := domains.GetBaseURLBySender(log.Addresser)
	apiTemplate_id := apiTemplate.Id + 1000000000
	mailTracker := maillog_stat.NewMailTracker(content, apiTemplate_id, messageId, log.Recipient, baseURL)
	if apiTemplate.TrackOpen == 1 {
		mailTracker.AppendTrackingPixel()
	}
	if apiTemplate.TrackClick == 1 {
		mailTracker.TrackLinks()
	}
	content = mailTracker.GetHTML()

	message := mail_service.NewMessage(subject, content)
	message.SetMessageID(messageId)
	if apiTemplate.FullName != "" {
		message.SetRealName(apiTemplate.FullName)
	}

	// Check again after rendering: a recipient may have opted out while queued.
	if _, err := loadAllowedApiRecipient(ctx, log); err != nil {
		return err
	}
	if err := sender.Send(message, []string{log.Recipient}); err != nil {
		return err
	}
	return nil
}

func preloadData(ctx context.Context, logs []ApiMailLog) (*CacheData, error) {
	// Collect all necessary IDs
	apiIds := make([]int, 0, len(logs))
	for _, log := range logs {
		apiIds = append(apiIds, log.ApiId)
	}
	// Batch query API templates
	var apiTemplates []entity.ApiTemplates
	err := g.DB().Model("api_templates").
		WhereIn("id", apiIds).
		Ctx(ctx).
		Scan(&apiTemplates)
	if err != nil {
		return nil, fmt.Errorf("failed to load API templates: %v", err)
	}
	// Collect template IDs
	templateIds := make([]int, 0, len(apiTemplates))
	for _, t := range apiTemplates {
		templateIds = append(templateIds, t.TemplateId)
	}
	// Batch query email templates
	var emailTemplates []entity.EmailTemplate
	err = g.DB().Model("email_templates").
		WhereIn("id", templateIds).
		Ctx(ctx).
		Scan(&emailTemplates)
	if err != nil {
		return nil, fmt.Errorf("failed to load email templates: %v", err)
	}
	// Build cache
	cache := &CacheData{
		ApiTemplates:   make(map[int]entity.ApiTemplates),
		EmailTemplates: make(map[int]entity.EmailTemplate),
		Contacts:       make(map[string]entity.Contact),
	}

	for _, t := range apiTemplates {
		cache.ApiTemplates[t.Id] = t
	}
	for _, t := range emailTemplates {
		cache.EmailTemplates[t.Id] = t
	}
	return cache, nil
}

// The group is captured at enqueue time. A missing group is a legacy or
// malformed job; it must be reconciled rather than guessed from an email.
func loadAllowedApiRecipient(ctx context.Context, log ApiMailLog) (entity.Contact, error) {
	var contact entity.Contact
	if log.GroupId <= 0 || strings.TrimSpace(log.Recipient) == "" {
		return contact, fmt.Errorf("recipient group unavailable; job requires reconciliation")
	}
	err := g.DB().Model("bm_contacts").Ctx(ctx).
		Where("email", log.Recipient).Where("group_id", log.GroupId).Scan(&contact)
	if err != nil {
		return entity.Contact{}, fmt.Errorf("could not verify recipient subscription")
	}
	if !apiRecipientAllowed(contact, log) {
		return entity.Contact{}, fmt.Errorf("recipient is not subscribed to the recorded group")
	}
	return contact, nil
}

func apiRecipientAllowed(contact entity.Contact, log ApiMailLog) bool {
	return log.GroupId > 0 && strings.TrimSpace(log.Recipient) != "" &&
		contact.Id > 0 && contact.GroupId == log.GroupId &&
		contact.Email == log.Recipient && contact.Active == 1
}

// send email
func sendApiMail(ctx context.Context, apiTemplate *entity.ApiTemplates, subject string, content string, log ApiMailLog) error {

	// create email sender
	sender, err := mail_service.NewEmailSenderWithLocal(log.Addresser)
	if err != nil {
		updateLogStatus(ctx, log.Id, 3, err.Error())
		return err
	}
	defer sender.Close()

	// generate message ID
	messageId := "<" + log.MessageId + ">"

	// add 1 billion to prevent conflict with marketing task id
	baseURL := domains.GetBaseURLBySender(log.Addresser)
	apiTemplate_id := apiTemplate.Id + 1000000000
	mailTracker := maillog_stat.NewMailTracker(content, apiTemplate_id, messageId, log.Recipient, baseURL)
	mailTracker.TrackLinks()
	mailTracker.AppendTrackingPixel()
	content = mailTracker.GetHTML()

	// create email message
	message := mail_service.NewMessage(subject, content)
	message.SetMessageID(messageId)

	// set sender display name
	if apiTemplate.FullName != "" {
		message.SetRealName(apiTemplate.FullName)
	}
	// send email

	if _, err := loadAllowedApiRecipient(ctx, log); err != nil {
		return err
	}
	err = sender.Send(message, []string{log.Recipient})
	if err != nil {
		errorMessage := public.LangCtx(ctx, "Failed to send email: {}", err.Error())
		updateLogStatus(ctx, log.Id, 3, errorMessage)
		return err
	}
	updateLogStatus(ctx, log.Id, 2, "")
	return nil
}

func updateLogStatus(ctx context.Context, id int64, status int, errorMsg string) {
	_, err := g.DB().Model("api_mail_logs").
		Where("id", id).
		Update(g.Map{
			"status":        status,
			"error_message": errorMsg,
			"send_time":     time.Now().Unix(),
		})
	if err != nil {
		g.Log().Error(ctx, "Failed to update mail log status:", err)
	}
}

// process mail content and subject
func processMailContentAndSubject(ctx context.Context, content, subject string, apiTemplate *entity.ApiTemplates, contact entity.Contact, log ApiMailLog) (string, string) {
	// unsubscribe link processing

	apiAttribs := make(map[string]interface{})
	if log.Attribs != nil {
		for k, v := range log.Attribs {
			apiAttribs[k] = v
		}
	}

	if apiTemplate.Unsubscribe == 1 {
		if !strings.Contains(content, "__UNSUBSCRIBE_URL__") && !strings.Contains(content, "{{ UnsubscribeURL . }}") {
			content = public.AddUnsubscribeButton(content)
		}

		domain := domains.GetBaseURLBySender(log.Addresser)

		jwtToken, _ := GenerateUnsubscribeJWT(log.Recipient, apiTemplate.TemplateId, apiTemplate.Id, contact.GroupId)
		var unsubscribeJumpURL string
		if contact.GroupId > 0 {
			unsubscribeJumpURL = fmt.Sprintf("%s/unsubscribe_new.html?jwt=%s",
				domain, jwtToken)

		} else {
			unsubscribeURL := fmt.Sprintf("%s/api/unsubscribe", domain)
			groupURL := fmt.Sprintf("%s/api/unsubscribe/user_group", domain)
			unsubscribeJumpURL = fmt.Sprintf("%s/unsubscribe.html?jwt=%s&email=%s&url_type=%s&url_unsubscribe=%s", domain, jwtToken, log.Recipient, groupURL, unsubscribeURL)
		}

		if contact.Id > 0 {
			engine := GetTemplateEngine()
			renderedContent, err := engine.RenderEmailTemplateWithAPI(ctx, content, &contact, nil, unsubscribeJumpURL, apiAttribs)
			if err == nil {
				content = renderedContent
			}
			renderedSubject, err := engine.RenderEmailTemplateWithAPI(ctx, subject, &contact, nil, unsubscribeJumpURL, apiAttribs)
			if err == nil {
				subject = renderedSubject
			}
		} else {
			content = strings.ReplaceAll(content, "{{ UnsubscribeURL . }}", unsubscribeJumpURL)
		}
	} else if contact.Id > 0 {
		engine := GetTemplateEngine()
		renderedContent, err := engine.RenderEmailTemplateWithAPI(ctx, content, &contact, nil, "", apiAttribs)
		if err == nil {
			content = renderedContent
		}
		renderedSubject, err := engine.RenderEmailTemplateWithAPI(ctx, subject, &contact, nil, "", apiAttribs)
		if err == nil {
			subject = renderedSubject
		}
	}
	return content, subject
}
