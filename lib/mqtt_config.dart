/// Configuración del broker MQTT (TBMQ).
///
/// IMPORTANTE: confirmar puerto y credenciales con la configuración del broker.
/// No subir contraseñas reales a un repositorio público.
class MqttConfig {
  static const String host = 'demo.tbmq.io';

  // 8883 = MQTT sobre TLS (cifrado). Usar 1883 solo para pruebas sin cifrado.
  static const int port = 8883;
  static const bool useTls = true;

  // Credenciales del cliente MQTT creadas en TBMQ.
  static const String username = 'TU_USUARIO';
  static const String password = 'TU_CLAVE';

  // Tópicos
  static const String topicDatos = 'inacap/proximidad'; // ESP32 -> app
  static const String topicComandos = 'inacap/basurero'; // app -> ESP32

  // Comandos que entiende el ESP32
  static const String cmdAbrir = 'ABRIR';
  static const String cmdCerrar = 'CERRAR';
}
