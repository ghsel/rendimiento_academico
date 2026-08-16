CREATE TABLE IF NOT EXISTS students (
    student_id VARCHAR(20) PRIMARY KEY,
    full_name VARCHAR(120) NOT NULL,
    career VARCHAR(120) NOT NULL,
    semester INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS academic_events (
    id BIGSERIAL PRIMARY KEY,
    event_id UUID UNIQUE NOT NULL,
    event_timestamp TIMESTAMPTZ NOT NULL,
    student_id VARCHAR(20) NOT NULL REFERENCES students(student_id),
    course_id VARCHAR(20) NOT NULL,
    event_type VARCHAR(40) NOT NULL,
    score NUMERIC(5,2),
    duration_seconds INTEGER,
    metadata JSONB
);

CREATE INDEX IF NOT EXISTS idx_events_student_time
ON academic_events(student_id, event_timestamp DESC);

CREATE TABLE IF NOT EXISTS student_metrics (
    student_id VARCHAR(20) PRIMARY KEY REFERENCES students(student_id),
    events_count INTEGER NOT NULL DEFAULT 0,
    average_score NUMERIC(6,2),
    participation_count INTEGER NOT NULL DEFAULT 0,
    total_duration_seconds BIGINT NOT NULL DEFAULT 0,
    last_event_at TIMESTAMPTZ,
    risk_level VARCHAR(20) NOT NULL DEFAULT 'NORMAL',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS student_alerts (
    id BIGSERIAL PRIMARY KEY,
    student_id VARCHAR(20) NOT NULL REFERENCES students(student_id),
    alert_type VARCHAR(50) NOT NULL,
    message TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO students(student_id, full_name, career, semester)
VALUES
('ST001','Ana Pérez','Ingeniería de Sistemas',4),
('ST002','Luis Quispe','Ingeniería de Sistemas',4),
('ST003','María Condori','Ingeniería de Sistemas',4),
('ST004','Carlos Mamani','Ingeniería de Sistemas',4),
('ST005','Sofía Vargas','Ingeniería de Sistemas',4),
('ST006','Diego Flores','Ingeniería de Sistemas',4),
('ST007','Valeria Choque','Ingeniería de Sistemas',4),
('ST008','Jorge Fernández','Ingeniería de Sistemas',4),
('ST009','Daniela Rojas','Ingeniería de Sistemas',4),
('ST010','Miguel Huanca','Ingeniería de Sistemas',4)
ON CONFLICT (student_id) DO NOTHING;
