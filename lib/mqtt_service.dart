import 'dart:async';
import 'dart:convert';
import 'package:mqtt_client/mqtt_client.dart';
import 'package:mqtt_client/mqtt_server_client.dart';
import 'mqtt_config.dart';

/// Servicio MQTT: conexión segura (TLS), reconexión automática,
/// recepción de datos del ESP32 y envío de comandos al basurero.
class MqttService {
  MqttServerClient? _client;
  Timer? _reintento;
  bool _cerrado = false;

  final _datosCtrl = StreamController<Map<String, dynamic>>.broadcast();
  final _estadoCtrl = StreamController<String>.broadcast();

  Stream<Map<String, dynamic>> get datos => _datosCtrl.stream;
  Stream<String> get estado => _estadoCtrl.stream;

  bool get conectado =>
      _client?.connectionStatus?.state == MqttConnectionState.connected;

  Future<void> conectar() async {
    if (_cerrado) return;
    final id = 'flutter_basurero_${DateTime.now().millisecondsSinceEpoch}';

    final client = MqttServerClient.withPort(
        MqttConfig.host, id, MqttConfig.port)
      ..secure = MqttConfig.useTls
      ..keepAlivePeriod = 30
      ..autoReconnect = true
      ..resubscribeOnAutoReconnect = true
      ..logging(on: false)
      ..onConnected = () => _estadoCtrl.add('Conectado')
      ..onDisconnected = _alDesconectar
      ..onAutoReconnect = () => _estadoCtrl.add('Reconectando...')
      ..onAutoReconnected = () => _estadoCtrl.add('Conectado');

    client.connectionMessage =
        MqttConnectMessage().withClientIdentifier(id).startClean();
    _client = client;

    try {
      _estadoCtrl.add('Conectando...');
      await client.connect(MqttConfig.username, MqttConfig.password);
    } catch (_) {
      client.disconnect();
      _estadoCtrl.add('Error de conexión');
      _programarReintento();
      return;
    }

    if (!conectado) {
      client.disconnect();
      _estadoCtrl.add('Error de conexión');
      _programarReintento();
      return;
    }

    client.subscribe(MqttConfig.topicDatos, MqttQos.atLeastOnce);
    client.updates!.listen((lista) {
      final msg = lista[0].payload as MqttPublishMessage;
      final texto =
          MqttPublishPayload.bytesToStringAsString(msg.payload.message);
      try {
        final json = jsonDecode(texto);
        if (json is Map<String, dynamic>) _datosCtrl.add(json);
      } catch (_) {
        // Mensaje que no es JSON válido: se ignora
      }
    });
  }

  // Si la conexión inicial falla, reintenta cada 10 segundos.
  void _programarReintento() {
    _reintento?.cancel();
    if (_cerrado) return;
    _reintento = Timer(const Duration(seconds: 10), conectar);
  }

  void _alDesconectar() {
    if (_cerrado) return;
    _estadoCtrl.add('Desconectado');
  }

  /// Devuelve true si el comando fue enviado.
  bool enviarComando(String comando) {
    if (!conectado) {
      _estadoCtrl.add('Sin conexión: comando no enviado');
      return false;
    }
    final builder = MqttClientPayloadBuilder()..addString(comando);
    _client!.publishMessage(
        MqttConfig.topicComandos, MqttQos.atLeastOnce, builder.payload!);
    return true;
  }

  void abrirTapa() => enviarComando(MqttConfig.cmdAbrir);
  void cerrarTapa() => enviarComando(MqttConfig.cmdCerrar);

  void cerrar() {
    _cerrado = true;
    _reintento?.cancel();
    _client?.disconnect();
    _datosCtrl.close();
    _estadoCtrl.close();
  }
}
