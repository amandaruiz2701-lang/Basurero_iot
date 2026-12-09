import 'dart:async';
import 'dart:convert';
import 'package:mqtt_client/mqtt_client.dart';
import 'package:mqtt_client/mqtt_server_client.dart';

class MqttService {
  // AJUSTAR: host y puerto de tu broker (TCP, no WebSocket)
  static const String host = 'demo.tbmq.io';
  static const int port = 1883;
  static const String topicDatos = 'inacap/proximidad';
  static const String topicComandos = 'inacap/basurero';

  late MqttServerClient _client;
  final _datosCtrl = StreamController<Map<String, dynamic>>.broadcast();
  final _estadoCtrl = StreamController<String>.broadcast();

  Stream<Map<String, dynamic>> get datos => _datosCtrl.stream;
  Stream<String> get estado => _estadoCtrl.stream;

  Future<void> conectar() async {
    final id = 'flutter_basurero_${DateTime.now().millisecondsSinceEpoch}';
    _client = MqttServerClient(host, id)
      ..port = port
      ..keepAlivePeriod = 30
      ..autoReconnect = true
      ..resubscribeOnAutoReconnect = true
      ..logging(on: false)
      ..onConnected = () => _estadoCtrl.add('Conectado')
      ..onDisconnected = () => _estadoCtrl.add('Desconectado')
      ..onAutoReconnect = () => _estadoCtrl.add('Reconectando...')
      ..onAutoReconnected = () => _estadoCtrl.add('Conectado');

    _client.connectionMessage = MqttConnectMessage()
        .withClientIdentifier(id)
        .startClean()
        .withWillQos(MqttQos.atLeastOnce);

    try {
      _estadoCtrl.add('Conectando...');
      await _client.connect();
    } catch (e) {
      _estadoCtrl.add('Error de conexión');
      _client.disconnect();
      return;
    }

    _client.subscribe(topicDatos, MqttQos.atLeastOnce);
    _client.updates!.listen((lista) {
      final msg = lista[0].payload as MqttPublishMessage;
      final texto =
          MqttPublishPayload.bytesToStringAsString(msg.payload.message);
      try {
        _datosCtrl.add(jsonDecode(texto) as Map<String, dynamic>);
      } catch (_) {
        // Mensaje que no es JSON: se ignora
      }
    });
  }

  void enviarComando(String comando) {
    if (_client.connectionStatus?.state != MqttConnectionState.connected) {
      _estadoCtrl.add('Sin conexión: comando no enviado');
      return;
    }
    final builder = MqttClientPayloadBuilder()..addString(comando);
    _client.publishMessage(
        topicComandos, MqttQos.atLeastOnce, builder.payload!);
  }

  void cerrar() {
    _client.disconnect();
    _datosCtrl.close();
    _estadoCtrl.close();
  }
}
