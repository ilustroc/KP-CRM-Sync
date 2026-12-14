-- Entirely synthetic, one interconnected row per captured table.
INSERT INTO migrations (id,migration,batch) VALUES (101,'fixture',1);
INSERT INTO users (id,name,email,role,password,remember_token) VALUES
    (101,'Persona sintética','cdc16@example.test','asesor','synthetic-password','synthetic-token');
INSERT INTO clientes_cuentas (id,numdoc,operacion,deuda_total,deuda_capital,fecha_compra,created_at,updated_at)
    VALUES (101,'00012345','000007','9999999999999999.98','12.30','2026-01-01','2026-01-01 12:00:00','2026-01-01 12:00:00');
INSERT INTO ccd_archivos (id,disk,path,sha256,size_bytes,mime_type,nombre_original,verified_at)
    VALUES (101,'fixture','fixture/sample.pdf',REPEAT('f',64),18446744073709551615,'application/pdf','sample.pdf','2026-01-01 12:00:00');
INSERT INTO pagos_lotes (id,archivo,usuario_id) VALUES (101,'sample.csv',101);
INSERT INTO ccd_association_runs (id,execution_id,mode,filters,batch_size,started_at)
    VALUES (101,'00000000-0000-0000-0000-000000000001','preview','{ "id": "0007" }',10,'2026-01-01 12:00:00');
INSERT INTO asignar_clientes (id,numdoc,operacion,cliente_cuenta_id,solicitante_user_id,asesor_destino_user_id,aprobado_por_user_id,fecha_solicitud)
    VALUES (101,'00012345','000007',101,101,101,101,'2026-01-01 09:00:00');
INSERT INTO cliente_bloqueos (id,user_id,numdoc) VALUES (101,101,'00012345');
INSERT INTO cna_solicitudes (id,nro_carta,numdoc,operaciones,monto_pagado)
    VALUES (101,'F-001','00012345','[ "000007" ]','18.20');
INSERT INTO ccd_clientes (id,numdoc,pdf,ccd_archivo_id) VALUES (101,'00012345','sample.pdf',101);
INSERT INTO pagos (id,lote_id,numdoc,operacion,monto_pagado) VALUES (101,101,'00012345','000007','9999999999999.98');
INSERT INTO promesas_pago (id,numdoc,fecha_promesa,monto,user_id,aprobado_por,pre_aprobado_por,rechazado_por)
    VALUES (101,'00012345','2026-01-01','9999999999999999.97',101,101,101,101);
INSERT INTO notifications (id,type,notifiable_type,notifiable_id,data)
    VALUES ('Avisó-😀','fixture','User',101,'synthetic-private-notification');
INSERT INTO ccd_cliente_cuenta (id,ccd_cliente_id,cliente_cuenta_id,confirmado_por_user_id) VALUES (101,101,101,101);
INSERT INTO promesa_cuotas (id,promesa_id,nro,fecha,monto) VALUES (101,101,1,'2026-01-01','9999999999.96');
INSERT INTO promesa_operaciones (id,promesa_id,operacion) VALUES (101,101,'000007');
