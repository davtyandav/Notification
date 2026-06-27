package com.davdavtyan.notification.payment;

import com.davdavtyan.notification.EmailService;
import com.kafka.avro.TuitionPaymentEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.YearMonth;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Locale;
import java.util.Objects;
import java.util.stream.Collectors;
import java.util.stream.Stream;

@Slf4j
@Service
@RequiredArgsConstructor
public class TuitionPaymentConsumer {

    private static final Locale RU = Locale.forLanguageTag("ru");
    private static final int LESSONS_PER_STAGE = 12;
    private static final DateTimeFormatter MONTH_FORMAT = DateTimeFormatter.ofPattern("LLLL yyyy", RU);
    private static final DateTimeFormatter DATE_TIME_FORMAT = DateTimeFormatter.ofPattern("dd.MM.yyyy HH:mm", RU);

    private final ProcessedEventRepository processedEventRepository;
    private final EmailService emailService;

    @KafkaListener(
            topics = "${kafka.topic.tuition-payment}",
            groupId = "notification-service-group",
            containerFactory = "tuitionPaymentKafkaListenerContainerFactory")
    @Transactional
    public void onTuitionPaymentEvent(TuitionPaymentEvent event) {
        String eventId = event.getEventId();

        if (processedEventRepository.existsById(eventId)) {
            log.info("Event {} already processed, skipping duplicate delivery", eventId);
            return;
        }

        if ("PAYMENT_SUCCEEDED".equals(event.getEventType())) {
            notifyStudent(event);
        }

        processedEventRepository.save(new ProcessedEvent(eventId, Instant.now()));
    }

    private void notifyStudent(TuitionPaymentEvent event) {
        if (event.getEmail() == null) {
            log.warn("Payment {} succeeded for user {}, but the event carries no e-mail address — skipping send",
                    event.getPaymentId(), event.getUserId());
            return;
        }

        String subject = event.getCourseName() == null
                ? "Оплата обучения получена"
                : "Оплата обучения получена: " + event.getCourseName();

        sendSafely(event.getEmail(), subject, buildSuccessBody(event));
    }

    private String buildSuccessBody(TuitionPaymentEvent event) {
        String fullName = Stream.of(event.getFirstName(), event.getLastName())
                .filter(Objects::nonNull)
                .collect(Collectors.joining(" "));

        StringBuilder body = new StringBuilder(String.format(
                "Здравствуйте, %s!%n%nВаша оплата обучения успешно получена.%n%nДетали платежа:%n",
                fullName.isBlank() ? "студент" : fullName));

        appendLine(body, "Номер платежа", String.valueOf(event.getPaymentId()));
        appendLine(body, "Курс", event.getCourseName());
        appendLine(body, "Этап оплаты", formatStage(event.getStage()));
        appendLine(body, "Месяц оплаты", formatMonth(event.getSemester()));
        appendLine(body, "Сумма", event.getAmount() + " " + event.getCurrency());
        appendLine(body, "Назначение платежа", event.getDescription());
        appendLine(body, "Дата оплаты", DATE_TIME_FORMAT.format(
                Instant.ofEpochMilli(event.getOccurredAt()).atZone(ZoneId.systemDefault())));

        return body.toString();
    }

    /** Строки без значения пропускаются — старые события могут не содержать новых полей. */
    private void appendLine(StringBuilder body, String label, String value) {
        if (value != null && !value.isBlank()) {
            body.append(String.format("%s: %s%n", label, value));
        }
    }

    /** Этап — это 12 уроков курса: этап 2 соответствует урокам 13–24. */
    private String formatStage(Integer stage) {
        if (stage == null) {
            return null;
        }
        int last = stage * LESSONS_PER_STAGE;
        return "%d (уроки %d–%d)".formatted(stage, last - LESSONS_PER_STAGE + 1, last);
    }

    /** semester есть только в старых событиях об оплате за месяц и имеет вид yyyy-MM. */
    private String formatMonth(String yearMonth) {
        return yearMonth == null ? null : MONTH_FORMAT.format(YearMonth.parse(yearMonth));
    }


    private void sendSafely(String to, String subject, String body) {
        try {
            emailService.sendEmail(to, subject, body);
        } catch (Exception e) {
            log.error("Failed to send notification email to {}", to, e);
        }
    }
}
