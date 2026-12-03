SELECT
  values->STATION_NO AS station_no,
  values->MACHINE_NO AS machine_no,
  `timestamp` AS sample_ts_ms,
  coalesce(node, node_name) AS source_node,
  coalesce(`group`, group_name) AS source_group,
  values->PRODUCT_CD AS product_cd,
  values->MODEL_NO AS model_no,
  values->SHIFTS_NO AS shifts_no,
  values->CLASS_NO AS class_no,
  values->EMPLOYEE_NO AS employee_no,
  values->WORK_DATE AS work_date,
  values->LINE_NO AS line_no,
  values->CHANGE_POINT_H_1 AS change_point_h_1,
  values->CHANGE_POINT_L_1 AS change_point_l_1,
  values->CHANGE_POINT_H_2 AS change_point_h_2,
  values->CHANGE_POINT_L_2 AS change_point_l_2,
  values->LOT_KBN AS lot_kbn,
  values->STATUS_NO AS status_no,
  values->Parts_NO AS parts_no,
  values->M1651 AS m1651,
  values->M1661 AS m1661,
  values->M1641 AS m1641
  FROM neuronStream
  WHERE coalesce(values->STATION_NO, '') != ''
    AND coalesce(values->MACHINE_NO, '') != ''
    AND coalesce(errors->M1651, 0) = 0
    AND values->M1651 = 1
    AND lag(values->M1651, 1, 1) OVER (PARTITION BY to_json(array_create(values->STATION_NO, values->MACHINE_NO)) WHEN values->M1651 IN (0, 1)) = 0
