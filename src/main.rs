use std::thread;
use std::time::{Duration, Instant};
use std::collections::HashMap;
use sysinfo::{System, Pid, UpdateKind, ProcessesToUpdate};

use lince::devices::sensors::dht11::Dht11Sensor;
use lince::devices::sensors::dht22::Dht22Sensor;
use lince::devices::sensors::ds18b20::Ds18b20Sensor;
use lince::devices::sensors::mhrd::MhRdSensor;
use lince::storage::memory::MemoryStorage;
use lince::core::traits::sensor::Sensor;
use lince::core::traits::storage::Storage;
use lince::network::mqtt::MqttCommunicator;
use lince::core::traits::communicator::Communicator;
use lince::core::SensorOutput;
use serde::Serialize;

/// Registro de evento (lectura o error)
#[derive(Debug, Clone, Serialize)]
struct EventRecord {
    iteration: u32,
    timestamp: std::time::SystemTime,
    sensor_name: String,
    event_type: EventType,
}

#[derive(Debug, Clone, Serialize)]
enum EventType {
    Success { data: String },
    Error { error_type: String, message: String },
    MqttError { message: String },
}

/// Métricas de rendimiento del sistema
#[derive(Debug, Clone, Serialize)]
struct SystemMetrics {
    iteration: u32,
    timestamp: std::time::SystemTime,
    cpu_usage: f32,          // Porcentaje de uso de CPU instantáneo
    memory_usage_mb: f64,    // Memoria usada por el proceso en MB
    memory_usage_kb: u64,    // Memoria en KB (como time)
    total_memory_mb: f64,    // Memoria total del sistema en MB
    memory_percent: f32,     // Porcentaje de memoria usada
    virtual_memory_mb: f64,  // Memoria virtual
}

/// Estructura para almacenar estadísticas de un sensor
#[derive(Debug, Clone)]
struct SensorStats {
    name: String,
    total_attempts: u32,
    successful_reads: u32,
    failed_reads: u32,
    temperatures: Vec<f32>,
    humidities: Vec<f32>,
    error_history: Vec<(u32, String)>,
    last_error_iteration: Option<u32>,
    last_success_iteration: Option<u32>,
}

impl SensorStats {
    fn new(name: &str) -> Self {
        Self {
            name: name.to_string(),
            total_attempts: 0,
            successful_reads: 0,
            failed_reads: 0,
            temperatures: Vec::new(),
            humidities: Vec::new(),
            error_history: Vec::new(),
            last_error_iteration: None,
            last_success_iteration: None,
        }
    }

    fn record_attempt(&mut self, iteration: u32, success: bool, error_msg: Option<String>) {
        self.total_attempts += 1;
        if success {
            self.successful_reads += 1;
            self.last_success_iteration = Some(iteration);
        } else {
            self.failed_reads += 1;
            self.last_error_iteration = Some(iteration);
            if let Some(msg) = error_msg {
                self.error_history.push((iteration, msg));
            }
        }
    }

    fn add_temperature(&mut self, temp: f32) {
        self.temperatures.push(temp);
    }

    fn add_humidity(&mut self, hum: f32) {
        self.humidities.push(hum);
    }

    fn success_rate(&self) -> f32 {
        if self.total_attempts == 0 {
            0.0
        } else {
            (self.successful_reads as f32 / self.total_attempts as f32) * 100.0
        }
    }

    fn avg_temperature(&self) -> Option<f32> {
        if self.temperatures.is_empty() {
            None
        } else {
            Some(self.temperatures.iter().sum::<f32>() / self.temperatures.len() as f32)
        }
    }

    fn avg_humidity(&self) -> Option<f32> {
        if self.humidities.is_empty() {
            None
        } else {
            Some(self.humidities.iter().sum::<f32>() / self.humidities.len() as f32)
        }
    }

    fn min_temperature(&self) -> Option<f32> {
        self.temperatures.iter().copied().min_by(|a, b| a.partial_cmp(b).unwrap())
    }

    fn max_temperature(&self) -> Option<f32> {
        self.temperatures.iter().copied().max_by(|a, b| a.partial_cmp(b).unwrap())
    }

    fn min_humidity(&self) -> Option<f32> {
        self.humidities.iter().copied().min_by(|a, b| a.partial_cmp(b).unwrap())
    }

    fn max_humidity(&self) -> Option<f32> {
        self.humidities.iter().copied().max_by(|a, b| a.partial_cmp(b).unwrap())
    }

    fn print_report(&self) {
        println!("\n{}", "=".repeat(60));
        println!("ESTADÍSTICAS: {}", self.name);
        println!("{}", "=".repeat(60));
        println!("Total de intentos:    {}", self.total_attempts);
        println!("Lecturas exitosas:    {}", self.successful_reads);
        println!("Lecturas fallidas:    {}", self.failed_reads);
        println!("Tasa de éxito:        {:.2}%", self.success_rate());
        
        if let Some(iter) = self.last_success_iteration {
            println!("Último éxito:         Iteración {}", iter);
        }
        if let Some(iter) = self.last_error_iteration {
            println!("Último error:         Iteración {}", iter);
        }
        
        if let Some(avg) = self.avg_temperature() {
            println!("\n--- TEMPERATURA ---");
            println!("Promedio:             {:.2} °C", avg);
            if let Some(min) = self.min_temperature() {
                println!("Mínima:               {:.2} °C", min);
            }
            if let Some(max) = self.max_temperature() {
                println!("Máxima:               {:.2} °C", max);
            }
        }

        if let Some(avg) = self.avg_humidity() {
            println!("\n--- HUMEDAD ---");
            println!("Promedio:             {:.2} %", avg);
            if let Some(min) = self.min_humidity() {
                println!("Mínima:               {:.2} %", min);
            }
            if let Some(max) = self.max_humidity() {
                println!("Máxima:               {:.2} %", max);
            }
        }

        if !self.error_history.is_empty() {
            println!("\n--- HISTORIAL DE ERRORES ({} registros) ---", self.error_history.len());
            let show_count = std::cmp::min(10, self.error_history.len());
            println!("Mostrando últimos {} errores:", show_count);
            for (iter, msg) in self.error_history.iter().rev().take(show_count) {
                println!("  • Iteración {}: {}", iter, msg);
            }
            if self.error_history.len() > 10 {
                println!("  ... y {} errores más", self.error_history.len() - 10);
            }
        }
        
        println!("{}", "=".repeat(60));
    }
}

/// Parsea la temperatura desde un texto del sensor
fn parse_temperature(text: &str) -> Option<f32> {
    if let Some(start) = text.find("Temp: ") {
        let temp_part = &text[start + 6..];
        if let Some(end) = temp_part.find('°') {
            temp_part[..end].trim().parse().ok()
        } else {
            None
        }
    } else if text.contains("°C") {
        text.split_whitespace().next()?.parse().ok()
    } else {
        None
    }
}

/// Parsea la humedad desde un texto del sensor
fn parse_humidity(text: &str) -> Option<f32> {
    if let Some(start) = text.find("Hum: ") {
        let hum_part = &text[start + 5..];
        if let Some(end) = hum_part.find('%') {
            hum_part[..end].trim().parse().ok()
        } else {
            None
        }
    } else {
        None
    }
}

fn main() {
    println!("\n INICIANDO PRUEBA DE SENSORES - DURACIÓN: 15 MIN");
    println!(" Intervalo de lectura: 10 segundos\n");

    // Configuración de pines
    const DHT22_PIN: u8 = 23;
    const DHT11_PIN: u8 = 17;
    const DS18B20_ID: &str = "28-00000b0e60f1"; 
    const MHRD_PIN: u8 = 27;
    
    const TEST_DURATION: Duration = Duration::from_secs(60*15);
    const READ_INTERVAL: Duration = Duration::from_secs(10);

    // Inicializar sistema de monitoreo
    let mut sys = System::new_all();
    let pid = Pid::from_u32(std::process::id());
    
    // Actualizar información del sistema
    sys.refresh_all();
    
    // Variables para acumular estadísticas
    let mut total_cpu_time = 0.0f32;
    let mut max_memory_kb = 0u64;
    
    println!(" INFORMACIÓN DEL SISTEMA:");
    println!("   Memoria total:       {:.2} MB", sys.total_memory() as f64 / 1024.0 / 1024.0);
    println!("   CPUs disponibles:    {}", sys.cpus().len());
    println!("   PID del proceso:     {}\n", pid);

    // Vector para almacenar métricas del sistema
    let mut system_metrics: Vec<SystemMetrics> = Vec::new();

    // Inicializar sensores
    let mut dht22 = match Dht22Sensor::new(DHT22_PIN) {
        Ok(s) => Some(s),
        Err(e) => {
            eprintln!(" Error inicializando DHT22: {:?}", e);
            None
        }
    };

    let mut dht11 = match Dht11Sensor::new(DHT11_PIN) {
        Ok(s) => Some(s),
        Err(e) => {
            eprintln!(" Error inicializando DHT11: {:?}", e);
            None
        }
    };

    let mut ds18b20 = match Ds18b20Sensor::new(DS18B20_ID) {
        Ok(s) => Some(s),
        Err(e) => {
            eprintln!(" Error inicializando DS18B20: {:?}", e);
            None
        }
    };

    let mut mhrd = match MhRdSensor::new(MHRD_PIN, true) {
        Ok(s) => Some(s),
        Err(e) => {
            eprintln!(" Error inicializando MH-RD: {:?}", e);
            None
        }
    };

    let mut storage = MemoryStorage::new();
    let mut event_log: Vec<EventRecord> = Vec::new();

    let mut mqtt = match MqttCommunicator::new("sensor_test", "localhost", 1883, "sensors/data") {
        Ok(c) => Some(c),
        Err(e) => {
            eprintln!(" Error creando comunicador MQTT: {:?}", e);
            eprintln!("Continuando sin MQTT...");
            None
        }
    };

    let mut stats: HashMap<String, SensorStats> = HashMap::new();
    stats.insert("DHT22".to_string(), SensorStats::new("DHT22"));
    stats.insert("DHT11".to_string(), SensorStats::new("DHT11"));
    stats.insert("DS18B20".to_string(), SensorStats::new("DS18B20"));
    stats.insert("MH-RD".to_string(), SensorStats::new("MH-RD (Rain Sensor)"));

    let start_time = Instant::now();
    let mut iteration = 0;

    println!(" Prueba iniciada a las {:?}", std::time::SystemTime::now());
    println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n");

    while start_time.elapsed() < TEST_DURATION {
        iteration += 1;
        let elapsed = start_time.elapsed();
        let remaining = TEST_DURATION.saturating_sub(elapsed);
        
        // Capturar métricas del sistema
        // Refrescar información específica del proceso actual
        sys.refresh_processes(ProcessesToUpdate::Some(&[pid]), true);
        sys.refresh_memory();
        
        if let Some(process) = sys.process(pid) {
            let cpu_usage = process.cpu_usage();
            let memory_bytes = process.memory();
            let memory_kb = memory_bytes / 1024;
            let memory_mb = memory_bytes as f64 / 1024.0 / 1024.0;
            let virtual_memory_mb = process.virtual_memory() as f64 / 1024.0 / 1024.0;
            let total_memory_mb = sys.total_memory() as f64 / 1024.0 / 1024.0;
            let memory_percent = (memory_bytes as f64 / sys.total_memory() as f64) * 100.0;
            
            // Acumular estadísticas
            total_cpu_time += cpu_usage;
            if memory_kb > max_memory_kb {
                max_memory_kb = memory_kb;
            }
            
            let metrics = SystemMetrics {
                iteration,
                timestamp: std::time::SystemTime::now(),
                cpu_usage,
                memory_usage_mb: memory_mb,
                memory_usage_kb: memory_kb,
                total_memory_mb,
                memory_percent: memory_percent as f32,
                virtual_memory_mb,
            };
            
            system_metrics.push(metrics.clone());
            
            println!(" Iteración {} |  Tiempo {:?} |  Restante: {:?}", 
                     iteration, 
                     Duration::from_secs(elapsed.as_secs()),
                     Duration::from_secs(remaining.as_secs()));
            println!("   CPU: {:.2}% | RAM: {:.2} MB ({:.2}%) | VIRT: {:.2} MB | RSS: {} KB", 
                     cpu_usage, memory_mb, memory_percent, virtual_memory_mb, memory_kb);
        }

        // --- Leer DHT22 ---
        if let Some(ref mut sensor) = dht22 {
            let stat = stats.get_mut("DHT22").unwrap();
            let mut result = sensor.read();
            for retry in 0..2 {
               if result.is_ok() {
                  break;
               }
               thread::sleep(Duration::from_millis(100));
               result = sensor.read();
           }
            match result {
                Ok(data) => {
                    stat.record_attempt(iteration, true, None);
                    println!("    DHT22:   {:?}", data);
                    
                    if let SensorOutput::Text(ref text) = data {
                        event_log.push(EventRecord {
                            iteration,
                            timestamp: std::time::SystemTime::now(),
                            sensor_name: "DHT22".to_string(),
                            event_type: EventType::Success { data: text.clone() },
                        });
                        
                        if let Some(temp) = parse_temperature(text) {
                            stat.add_temperature(temp);
                        }
                        if let Some(hum) = parse_humidity(text) {
                            stat.add_humidity(hum);
                        }
                        
                        let _ = storage.save(data.clone());
                        if let Some(ref mut m) = mqtt {
                            let payload = format!("DHT22: {}", text);
                            if let Err(e) = m.send(payload.as_bytes()) {
                                let error_msg = format!("Error MQTT: {:?}", e);
                                eprintln!("    {}", error_msg);
                                event_log.push(EventRecord {
                                    iteration,
                                    timestamp: std::time::SystemTime::now(),
                                    sensor_name: "DHT22".to_string(),
                                    event_type: EventType::MqttError { message: error_msg },
                                });
                            }
                        }
                    }
                }
                Err(e) => {
                    let error_msg = format!("{:?}", e);
                    stat.record_attempt(iteration, false, Some(error_msg.clone()));
                    eprintln!("   DHT22:   Error: {:?}", e);
                    
                    event_log.push(EventRecord {
                        iteration,
                        timestamp: std::time::SystemTime::now(),
                        sensor_name: "DHT22".to_string(),
                        event_type: EventType::Error { 
                            error_type: "SensorError".to_string(),
                            message: error_msg 
                        },
                    });
                }
            }
        }

        thread::sleep(Duration::from_millis(500));

        // --- Leer DHT11 ---
        if let Some(ref mut sensor) = dht11 {
            let stat = stats.get_mut("DHT11").unwrap();
            let mut result = sensor.read();
            for retry in 0..2 {
               if result.is_ok() {
                  break;
               }
               thread::sleep(Duration::from_millis(100));
               result = sensor.read();
           }
            match result {
                Ok(data) => {
                    stat.record_attempt(iteration, true, None);
                    println!("    DHT11:   {:?}", data);
                    
                    if let SensorOutput::Text(ref text) = data {
                        event_log.push(EventRecord {
                            iteration,
                            timestamp: std::time::SystemTime::now(),
                            sensor_name: "DHT11".to_string(),
                            event_type: EventType::Success { data: text.clone() },
                        });
                        
                        if let Some(temp) = parse_temperature(text) {
                            stat.add_temperature(temp);
                        }
                        if let Some(hum) = parse_humidity(text) {
                            stat.add_humidity(hum);
                        }
                        
                        let _ = storage.save(data.clone());
                        if let Some(ref mut m) = mqtt {
                            let payload = format!("DHT11: {}", text);
                            if let Err(e) = m.send(payload.as_bytes()) {
                                let error_msg = format!("Error MQTT: {:?}", e);
                                eprintln!("    {}", error_msg);
                                event_log.push(EventRecord {
                                    iteration,
                                    timestamp: std::time::SystemTime::now(),
                                    sensor_name: "DHT11".to_string(),
                                    event_type: EventType::MqttError { message: error_msg },
                                });
                            }
                        }
                    }
                }
                Err(e) => {
                    let error_msg = format!("{:?}", e);
                    stat.record_attempt(iteration, false, Some(error_msg.clone()));
                    eprintln!("   DHT11:   Error: {:?}", e);
                    
                    event_log.push(EventRecord {
                        iteration,
                        timestamp: std::time::SystemTime::now(),
                        sensor_name: "DHT11".to_string(),
                        event_type: EventType::Error { 
                            error_type: "SensorError".to_string(),
                            message: error_msg 
                        },
                    });
                }
            }
        }

        thread::sleep(Duration::from_millis(500));

        // --- Leer DS18B20 ---
        if let Some(ref mut sensor) = ds18b20 {
            let stat = stats.get_mut("DS18B20").unwrap();
            match sensor.read() {
                Ok(data) => {
                    stat.record_attempt(iteration, true, None);
                    println!("    DS18B20: {:?}", data);
                    
                    if let SensorOutput::Text(ref text) = data {
                        event_log.push(EventRecord {
                            iteration,
                            timestamp: std::time::SystemTime::now(),
                            sensor_name: "DS18B20".to_string(),
                            event_type: EventType::Success { data: text.clone() },
                        });
                        
                        if let Some(temp) = parse_temperature(text) {
                            stat.add_temperature(temp);
                        }
                        
                        let _ = storage.save(data.clone());
                        if let Some(ref mut m) = mqtt {
                            let payload = format!("DS18B20: {}", text);
                            if let Err(e) = m.send(payload.as_bytes()) {
                                let error_msg = format!("Error MQTT: {:?}", e);
                                eprintln!("    {}", error_msg);
                                event_log.push(EventRecord {
                                    iteration,
                                    timestamp: std::time::SystemTime::now(),
                                    sensor_name: "DS18B20".to_string(),
                                    event_type: EventType::MqttError { message: error_msg },
                                });
                            }
                        }
                    }
                }
                Err(e) => {
                    let error_msg = format!("{:?}", e);
                    stat.record_attempt(iteration, false, Some(error_msg.clone()));
                    eprintln!("   DS18B20: Error: {:?}", e);
                    
                    event_log.push(EventRecord {
                        iteration,
                        timestamp: std::time::SystemTime::now(),
                        sensor_name: "DS18B20".to_string(),
                        event_type: EventType::Error { 
                            error_type: "SensorError".to_string(),
                            message: error_msg 
                        },
                    });
                }
            }
        }

        thread::sleep(Duration::from_millis(500));

        // --- Leer MH-RD ---
        if let Some(ref mut sensor) = mhrd {
            let stat = stats.get_mut("MH-RD").unwrap();
            match sensor.read() {
                Ok(data) => {
                    stat.record_attempt(iteration, true, None);
                    println!("   MH-RD:   {:?}", data);
                    
                    if let SensorOutput::Text(ref text) = data {
                        event_log.push(EventRecord {
                            iteration,
                            timestamp: std::time::SystemTime::now(),
                            sensor_name: "MH-RD".to_string(),
                            event_type: EventType::Success { data: text.clone() },
                        });
                        
                        let _ = storage.save(data.clone());
                        if let Some(ref mut m) = mqtt {
                            let payload = format!("MH-RD: {}", text);
                            if let Err(e) = m.send(payload.as_bytes()) {
                                let error_msg = format!("Error MQTT: {:?}", e);
                                eprintln!("    {}", error_msg);
                                event_log.push(EventRecord {
                                    iteration,
                                    timestamp: std::time::SystemTime::now(),
                                    sensor_name: "MH-RD".to_string(),
                                    event_type: EventType::MqttError { message: error_msg },
                                });
                            }
                        }
                    }
                }
                Err(e) => {
                    let error_msg = format!("{:?}", e);
                    stat.record_attempt(iteration, false, Some(error_msg.clone()));
                    eprintln!("   MH-RD:   Error: {:?}", e);
                    
                    event_log.push(EventRecord {
                        iteration,
                        timestamp: std::time::SystemTime::now(),
                        sensor_name: "MH-RD".to_string(),
                        event_type: EventType::Error { 
                            error_type: "SensorError".to_string(),
                            message: error_msg 
                        },
                    });
                }
            }
        }

        println!();

        let next_read = start_time + (READ_INTERVAL * iteration);
        let now = Instant::now();
        if next_read > now {
            thread::sleep(next_read - now);
        }
    }

    println!("\n PRUEBA FINALIZADA\n");
    println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n");

    // Análisis de métricas del sistema
    if !system_metrics.is_empty() {
        println!("\n ESTADÍSTICAS DE RENDIMIENTO DEL SISTEMA");
        println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
        
        let avg_cpu: f32 = system_metrics.iter().map(|m| m.cpu_usage).sum::<f32>() / system_metrics.len() as f32;
        let max_cpu = system_metrics.iter().map(|m| m.cpu_usage).fold(0.0f32, f32::max);
        let min_cpu = system_metrics.iter().map(|m| m.cpu_usage).fold(f32::MAX, f32::min);
        
        let avg_mem: f64 = system_metrics.iter().map(|m| m.memory_usage_mb).sum::<f64>() / system_metrics.len() as f64;
        let max_mem = system_metrics.iter().map(|m| m.memory_usage_mb).fold(0.0f64, f64::max);
        let min_mem = system_metrics.iter().map(|m| m.memory_usage_mb).fold(f64::MAX, f64::min);
        
        let avg_vmem: f64 = system_metrics.iter().map(|m| m.virtual_memory_mb).sum::<f64>() / system_metrics.len() as f64;
        
        println!("\n--- USO DE CPU ---");
        println!("Promedio:             {:.2}%", avg_cpu);
        println!("Mínimo:               {:.2}%", min_cpu);
        println!("Máximo:               {:.2}%", max_cpu);
        println!("CPU acumulado:        {:.2}%", total_cpu_time);
        
        println!("\n--- USO DE MEMORIA FÍSICA (RSS) ---");
        println!("Promedio:             {:.2} MB ({} KB)", avg_mem, (avg_mem * 1024.0) as u64);
        println!("Mínimo:               {:.2} MB", min_mem);
        println!("Máximo:               {:.2} MB ({} KB) ", max_mem, max_memory_kb);
        
        println!("\n--- MEMORIA VIRTUAL ---");
        println!("Promedio:             {:.2} MB", avg_vmem);
        
        println!("\n--- COMPARACIÓN CON 'time' ---");
        println!("Maximum resident set size (sysinfo): {} KB", max_memory_kb);
        println!("(Comparable con 'Maximum resident set size' de time)");
        
        let test_duration_secs = TEST_DURATION.as_secs() as f32;
        let avg_cpu_fraction = avg_cpu / 100.0;
        println!("\n--- ESTIMACIÓN DE TIEMPO CPU ---");
        println!("Duración test:        {:.2} segundos", test_duration_secs);
        println!("CPU promedio:         {:.2}%", avg_cpu);
        println!("Tiempo CPU estimado:  {:.2} segundos", test_duration_secs * avg_cpu_fraction);
        
        println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n");
        
        // Guardar métricas del sistema en JSON
        if let Ok(json) = serde_json::to_string_pretty(&system_metrics) {
            if let Err(e) = std::fs::write("system_metrics.json", json) {
                eprintln!(" No se pudo guardar system_metrics.json: {}", e);
            } else {
                println!(" Métricas del sistema guardadas en: system_metrics.json");
            }
        }
    }

    // Mostrar estadísticas finales de sensores
    println!("\n REPORTE DE ESTADÍSTICAS FINALES\n");
    
    for sensor_name in ["DHT22", "DHT11", "DS18B20", "MH-RD"] {
        if let Some(stat) = stats.get(sensor_name) {
            stat.print_report();
        }
    }

    // Resumen de almacenamiento
    if let Ok(stored_data) = storage.list() {
        println!("\n RESUMEN DE ALMACENAMIENTO");
        println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
        println!("Total de lecturas almacenadas: {}", stored_data.len());
        println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n");
    }

    // Análisis del log de eventos
    println!("\n ANÁLISIS DEL LOG DE EVENTOS");
    println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
    println!("Total de eventos registrados: {}", event_log.len());
    
    let mut success_count = 0;
    let mut error_count = 0;
    let mut mqtt_error_count = 0;
    
    for event in &event_log {
        match event.event_type {
            EventType::Success { .. } => success_count += 1,
            EventType::Error { .. } => error_count += 1,
            EventType::MqttError { .. } => mqtt_error_count += 1,
        }
    }
    
    println!("  • Lecturas exitosas:    {}", success_count);
    println!("  • Errores de sensores:  {}", error_count);
    println!("  • Errores MQTT:         {}", mqtt_error_count);
    
    println!("\n DETECCIÓN DE FALLOS Y RECUPERACIONES:");
    for sensor_name in ["DHT22", "DHT11", "DS18B20", "MH-RD"] {
        let sensor_events: Vec<_> = event_log.iter()
            .filter(|e| e.sensor_name == sensor_name)
            .collect();
        
        if sensor_events.is_empty() {
            continue;
        }
        
        println!("\n  {} ({} eventos):", sensor_name, sensor_events.len());
        
        let mut last_was_error = false;
        let mut error_start: Option<u32> = None;
        
        for event in sensor_events {
            match &event.event_type {
                EventType::Error { .. } => {
                    if !last_was_error {
                        error_start = Some(event.iteration);
                        println!("     Fallo detectado en iteración {}", event.iteration);
                    }
                    last_was_error = true;
                }
                EventType::Success { .. } => {
                    if last_was_error {
                        if let Some(start) = error_start {
                            let duration = event.iteration - start;
                            println!("    Recuperado en iteración {} (duración: {} iteraciones)", 
                                     event.iteration, duration);
                        }
                    }
                    last_was_error = false;
                    error_start = None;
                }
                EventType::MqttError { .. } => {
                    // Los errores MQTT no cambian el estado del sensor
                }
            }
        }
        
        if last_was_error {
            println!("     Sensor permanece con error hasta el final de la prueba");
        }
    }
    
    println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n");

    // Guardar log completo en JSON
    if let Ok(json) = serde_json::to_string_pretty(&event_log) {
        if let Err(e) = std::fs::write("event_log.json", json) {
            eprintln!(" No se pudo guardar event_log.json: {}", e);
        } else {
            println!(" Log completo guardado en: event_log.json");
        }
    }

    println!("\n Programa finalizado exitosamente\n");
}