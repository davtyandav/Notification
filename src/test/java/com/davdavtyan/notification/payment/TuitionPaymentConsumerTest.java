package com.davdavtyan.notification.payment;

import com.davdavtyan.notification.EmailService;
import com.kafka.avro.TuitionPaymentEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TuitionPaymentConsumerTest {

    @Mock
    private ProcessedEventRepository processedEventRepository;

    @Mock
    private EmailService emailService;

    private TuitionPaymentConsumer consumer;

    @BeforeEach
    void setUp() {
        consumer = new TuitionPaymentConsumer(processedEventRepository, emailService);
    }

    private TuitionPaymentEvent eventOfType(String eventId, String eventType) {
        return TuitionPaymentEvent.newBuilder()
                .setEventId(eventId)
                .setEventType(eventType)
                .setPaymentId(42L)
                .setUserId(7L)
                .setAmount("100.00")
                .setCurrency("USD")
                .setCourseId(null)
                .setSemester(null)
                .setFailureReason(null)
                .setFirstName("Ivan")
                .setLastName("Petrov")
                .setEmail("ivan.petrov@example.com")
                .setPhone(null)
                .setOccurredAt(System.currentTimeMillis())
                .build();
    }

    @Test
    void duplicateEvent_isSkippedAndNotMarkedAgain() {
        String eventId = UUID.randomUUID().toString();
        when(processedEventRepository.existsById(eventId)).thenReturn(true);

        consumer.onTuitionPaymentEvent(eventOfType(eventId, "PAYMENT_SUCCEEDED"));

        verify(processedEventRepository, never()).save(any());
    }

    @Test
    void newEvent_isMarkedProcessedExactlyOnce() {
        String eventId = UUID.randomUUID().toString();
        when(processedEventRepository.existsById(eventId)).thenReturn(false);

        consumer.onTuitionPaymentEvent(eventOfType(eventId, "PAYMENT_SUCCEEDED"));

        verify(processedEventRepository).save(any(ProcessedEvent.class));
    }

    @Test
    void succeededEvent_emailContainsPaymentDetails() {
        String eventId = UUID.randomUUID().toString();
        TuitionPaymentEvent event = eventOfType(eventId, "PAYMENT_SUCCEEDED");
        event.setCourseName("Java Basics");
        event.setDescription("Tuition fee payment");
        event.setStage(2);

        consumer.onTuitionPaymentEvent(event);

        ArgumentCaptor<String> body = ArgumentCaptor.forClass(String.class);
        verify(emailService).sendEmail(
                eq("ivan.petrov@example.com"),
                eq("Оплата обучения получена: Java Basics"),
                body.capture());
        assertThat(body.getValue())
                .contains("Ivan Petrov")
                .contains("Номер платежа: 42")
                .contains("Курс: Java Basics")
                .contains("Этап оплаты: 2 (уроки 13–24)")
                .contains("Сумма: 100.00 USD")
                .contains("Назначение платежа: Tuition fee payment");
    }

    @Test
    void succeededEventWithEmail_sendsNotification() {
        String eventId = UUID.randomUUID().toString();
        when(processedEventRepository.existsById(eventId)).thenReturn(false);

        consumer.onTuitionPaymentEvent(eventOfType(eventId, "PAYMENT_SUCCEEDED"));

        verify(emailService).sendEmail(
                org.mockito.ArgumentMatchers.eq("ivan.petrov@example.com"),
                org.mockito.ArgumentMatchers.anyString(),
                org.mockito.ArgumentMatchers.anyString());
    }
}
