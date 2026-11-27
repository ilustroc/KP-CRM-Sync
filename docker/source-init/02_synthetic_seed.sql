-- ============================================================================
-- Datos sintéticos para pruebas de desarrollo e integración
-- ============================================================================

USE `u480021566_kpinvest_bd`;

-- 1. Usuarios sintéticos
INSERT INTO `users` (`id`, `name`, `email`, `role`, `supervisor_id`, `password`, `active`, `is_active`, `created_at`, `updated_at`) VALUES
(1, 'Admin Sistema', 'admin@kpinvest.pe', 'administrador', NULL, '$2y$10$synthetic_hash_admin', 1, 1, '2026-01-01 10:00:00', '2026-01-01 10:00:00'),
(2, 'Juan Supervisor', 'juan.supervisor@kpinvest.pe', 'supervisor', NULL, '$2y$10$synthetic_hash_sup', 1, 1, '2026-01-01 10:00:00', '2026-01-01 10:00:00'),
(3, 'Carlos Asesor', 'carlos.asesor@kpinvest.pe', 'asesor', 2, '$2y$10$synthetic_hash_ase1', 1, 1, '2026-01-01 10:00:00', '2026-01-01 10:00:00'),
(4, 'Maria Asesor', 'maria.asesor@kpinvest.pe', 'asesor', 2, '$2y$10$synthetic_hash_ase2', 1, 1, '2026-01-01 10:00:00', '2026-01-01 10:00:00'),
(5, 'Pedro Asesor', 'pedro.asesor@kpinvest.pe', 'asesor', 2, '$2y$10$synthetic_hash_ase3', 1, 1, '2026-01-01 10:00:00', '2026-01-01 10:00:00');

-- 2. Cuentas sintéticas (con ceros iniciales en numdoc y operacion, y montos decimales)
INSERT INTO `clientes_cuentas` (`id`, `numdoc`, `cuenta`, `nombre`, `dpto`, `operacion`, `entidad`, `producto`, `cosecha`, `moneda`, `fecha_compra`, `fecha_castigo`, `deuda_capital`, `interes`, `deuda_total`, `direccion`, `provincia`, `distrito`) VALUES
(101, '00123456', 'CTA-001', 'CLIENTE DE PRUEBA UNO', 'LIMA', '000987654321', 'BANCO_ALFA', 'PRESTAMO_PERSONAL', '2025-01', 'PEN', '2025-01-15', '2025-06-30', 15420.50, 1200.75, 16621.25, 'AV. AREQUIPA 1234', 'LIMA', 'LINCE'),
(102, '00123457', 'CTA-002', 'CLIENTE DE PRUEBA DOS', 'AREQUIPA', '000987654322', 'BANCO_BETA', 'TARJETA_CREDITO', '2025-02', 'USD', '2025-02-10', '2025-07-15', 3450.00, 250.00, 3700.00, 'CALLE MERCADERES 567', 'AREQUIPA', 'AREQUIPA'),
(103, '00123458', 'CTA-003', 'CLIENTE DE PRUEBA TRES', 'CUSCO', '000987654323', 'BANCO_ALFA', 'PRESTAMO_AUTO', '2025-01', 'PEN', '2025-01-20', '2025-08-01', 28900.00, 3100.50, 32000.50, 'AV. EL SOL 890', 'CUSCO', 'WANCHAQ');

-- 3. Asignaciones sintéticas
INSERT INTO `asignar_clientes` (`id`, `numdoc`, `operacion`, `name`) VALUES
(1, '00123456', '000987654321', 'Carlos Asesor'),
(2, '00123457', '000987654322', 'Maria Asesor'),
(3, '00123458', '000987654323', 'Pedro Asesor');
