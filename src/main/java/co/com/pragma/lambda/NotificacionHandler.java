package co.com.pragma.lambda;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestHandler;
import com.amazonaws.services.lambda.runtime.events.SQSEvent;
import com.google.gson.Gson;
import software.amazon.awssdk.services.sns.SnsClient;
import software.amazon.awssdk.services.sns.model.PublishRequest;

import java.math.BigDecimal;
import java.text.NumberFormat;
import java.util.Locale;

public class NotificacionHandler implements RequestHandler<SQSEvent, Void> {

  private final SnsClient snsClient = SnsClient.builder().build();
  private final Gson gson = new Gson();
  private final String SNS_TOPIC_ARN = System.getenv("SNS_TOPIC_ARN");

  @Override
  public Void handleRequest(SQSEvent sqsEvent, Context context) {
    var logger = context.getLogger();
    logger.log("Procesando " + sqsEvent.getRecords().size() + " mensajes.");

    for (SQSEvent.SQSMessage message : sqsEvent.getRecords()) {
      try {
        String messageBody = message.getBody();
        NotificacionMessageDTO notificacion = gson.fromJson(messageBody, NotificacionMessageDTO.class);

        boolean isAprobada = "APROBADA".equalsIgnoreCase(notificacion.estado());
        String estadoLegible = isAprobada ? "Aprobada" : "Rechazada";

        NumberFormat currencyFormatter = NumberFormat.getCurrencyInstance(Locale.forLanguageTag("es-CO"));
        String montoFormateado = currencyFormatter.format(notificacion.monto());

        String textoMensaje = String.format(
            "Hola %s,\n\n" +
                "Tu solicitud de crédito #%s ha sido procesada.\n" +
                "Monto solicitado: %s\n" +
                "Plazo: %d meses\n" +
                "Decisión final: %s\n\n" +
                "%s\n\n" +
                "Gracias por confiar en CrediYa.",
            notificacion.nombreCliente(),
            notificacion.solicitudId(),
            montoFormateado,
            notificacion.plazo(),
            estadoLegible,
            isAprobada
                ? "En breve, uno de nuestros asesores se pondrá en contacto contigo."
                : "Si deseas más detalles o explorar otras opciones, contacta a nuestro equipo de soporte.");

        PublishRequest publishRequest = PublishRequest.builder()
            .topicArn(SNS_TOPIC_ARN)
            .subject("Resolución de tu Solicitud de Crédito CrediYa #" + notificacion.solicitudId())
            .message(textoMensaje)
            .build();

        snsClient.publish(publishRequest);
        logger.log("Notificación publicada en SNS para la solicitud: " + notificacion.solicitudId());

      } catch (Exception e) {
        logger.log("ERROR al procesar el mensaje " + message.getMessageId() + ": " + e.toString());
      }
    }
    return null;
  }

  private record NotificacionMessageDTO(
      String usuarioId,
      String email,
      String estado,
      String solicitudId,
      Integer plazo,
      BigDecimal monto,
      String nombreCliente) {
  }
}
