# BÀI THI / BÀI TẬP: SS3_HW4_NguyenVietNam

**Họ và tên:** Nguyễn Việt Nam  
**Bài tập:** Bài 4 — Sáng tạo: Module ETL Resume Parser (Rikkei Academy HR)  

---

## 1. Sơ Đồ ASCII Luồng Đi Của Dữ Liệu (ETL Data Flow Architecture)

```text
  [ Raw Resume Text ] (Input CV thô phi cấu trúc)
          │
          ▼
   ┌──────────────┐
   │ EXTRACT Step │ ──► Tạo Prompt chuẩn hoá + đính kèm {formatInstructions}
   └──────────────┘
          │
          ▼
  ┌────────────────┐
  │ ChatModel API  │ ──► Gửi request tới LLM (ví dụ: OpenAI / Local Qwen)
  └────────────────┘     (Thực hiện NGOÀI phạm vi @Transactional)
          │
          ▼
 ┌──────────────────┐
 │ TRANSFORM Step   │ ──► BeanOutputConverter giải tuần tự hóa chuỗi JSON 
 └──────────────────┘     thành đối tượng Java Record: CandidateExtraction
          │
          ▼
  ┌────────────────┐
  │ VALIDATION Step│ ──► Kiểm tra điều kiện nghiệp vụ:
  └────────────────┘     • fullName không trống (NotBlank)
                         • email đúng định dạng Regex
                         • yearsExperience >= 0
          │
          ├──────────────────────────┐
      [ Hợp lệ ]                 [ Không hợp lệ ]
          │                          │
          ▼                          ▼
   ┌─────────────┐            ┌────────────────────┐
   │ LOAD Step   │            │ Throw Business     │
   └─────────────┘            │ Exception & Reject │
          │                   └────────────────────┘
          ▼
  ┌────────────────┐
  │ Candidate      │ ──► Chuyển Record sang JPA @Entity Candidate
  │ Repository     │ ──► Mở connection DB trong phương thức saveCandidateTransaction()
  └────────────────┘     và commit vào Database
          │
          ▼
  [ Database (PostgreSQL / MySQL) ]
```

---

## 2. Phân Tích Trade-Off Chuyên Sâu Về `@Transactional` Với API LLM Call

Trong kiến trúc Spring Framework, việc quản lý phạm vi giao dịch (`@Transactional`) đối với phương thức có gọi API bên thứ 3 (như LLM) đóng vai trò sống còn đến hiệu năng và tính ổn định của hệ thống.

### Kịch bản A: Đặt `@Transactional` BAO GỒM cả lệnh gọi LLM ChatModel API

```java
@Transactional // ❌ ANTI-PATTERN khi gọi API mạng tốn thời gian
public void processResume(String resumeText) {
    // 1. Mở Connection từ HikariCP Pool
    // 2. Lệnh gọi API LLM tốn 10 - 20 giây
    CandidateExtraction extraction = chatModel.call(...);
    // 3. Validation & Save DB
}
```

* **Nhược điểm nghiêm trọng (Connection Pooling Exhaustion):**
  * Ngay khi phương thức có `@Transactional` được gọi, Spring sẽ lấy 1 database connection từ Connection Pool (như HikariCP) và giữ liên kết này suốt thời gian thực thi phương thức.
  * Việc gọi LLM API là một tác vụ I/O qua mạng chậm (network-bound I/O), mất từ 5s đến 30s. Trong suốt 30s này, **Database Connection bị chiếm dụng ở trạng thái nhàn rỗi (idle connection)**.
  * Nếu có 10–20 ứng viên nộp CV cùng lúc, Connection Pool sẽ lập tức bị cạn kiệt (pool exhaustion). Toàn bộ các request khác của ứng dụng (ngay cả các API đọc DB nhẹ) đều bị nghẽn và rơi vào trạng thái `SQLTransientConnectionException: Connection is not available`.
* **Ưu điểm:**
  * Cú pháp đơn giản, tự động rollback DB nếu có bất kỳ ngoại lệ nào xảy ra trong toàn bộ quy trình.

---

### Kịch bản B (KHUYÊN DÙNG): Đặt Lệnh Gọi LLM BÊN NGOÀI Phạm Vi `@Transactional`

```java
// ✅ BEST PRACTICE: Tách rời LLM Call và DB Transaction
public Candidate processResume(String resumeText) {
    // 1. EXTRACT & TRANSFORM: Gọi API LLM (Không chiếm dụng DB Connection)
    CandidateExtraction extraction = extractCandidateFromLLM(resumeText);
    
    // 2. VALIDATE: Kiểm tra dữ liệu
    validateCandidate(extraction);
    
    // 3. LOAD: Chỉ mở DB Transaction trong khoảng thời gian cực ngắn (vài ms) để lưu DB
    return candidateRepository.save(mapToEntity(extraction));
}
```

* **Ưu điểm vượt trội:**
  * **Tối ưu Connection Pool:** Database Connection chỉ được lấy ra trong khoảng thời gian rất ngắn (vài miligiây) tại bước `LOAD` để thực hiện câu lệnh `INSERT`. Giảm nguy cơ cạn kiệt connection pool xuống mức gần bằng 0.
  * **Giảm rủi ro Transaction Timeout:** Tránh được lỗi giao dịch bị timeout do mạng chập chờn khi chờ LLM phản hồi.
* **Xử lý Rollback / Failure:**
  * Nếu LLM API lỗi hoặc Validation thất bại, do chưa có DB Transaction nào được mở nên không cần tốn chi phí rollback Database.
  * Nếu lưu DB thất bại ở bước cuối, Spring Data JPA vẫn tự động rollback riêng transaction ngắn đó.

---

## 3. Mã Nguồn Java Hoàn Chỉnh

### A. Java Record `CandidateExtraction` (Transform Object)

```java
package com.rikkei.hr.dto;

import java.util.List;

public record CandidateExtraction(
    String fullName,
    String phone,
    String email,
    List<String> skills,
    int yearsExperience
) {}
```

---

### B. JPA Entity `Candidate` & Repository

```java
package com.rikkei.hr.entity;

import jakarta.persistence.*;
import java.util.List;

@Entity
@Table(name = "candidates")
public class Candidate {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false)
    private String fullName;

    private String phone;

    @Column(nullable = false, unique = true)
    private String email;

    @ElementCollection
    @CollectionTable(name = "candidate_skills", joinColumns = @JoinColumn(name = "candidate_id"))
    @Column(name = "skill")
    private List<String> skills;

    private int yearsExperience;

    public Candidate() {}

    public Candidate(String fullName, String phone, String email, List<String> skills, int yearsExperience) {
        this.fullName = fullName;
        this.phone = phone;
        this.email = email;
        this.skills = skills;
        this.yearsExperience = yearsExperience;
    }

    // Getters & Setters
    public Long getId() { return id; }
    public String getFullName() { return fullName; }
    public void setFullName(String fullName) { this.fullName = fullName; }
    public String getPhone() { return phone; }
    public void setPhone(String phone) { this.phone = phone; }
    public String getEmail() { return email; }
    public void setEmail(String email) { this.email = email; }
    public List<String> getSkills() { return skills; }
    public void setSkills(List<String> skills) { this.skills = skills; }
    public int getYearsExperience() { return yearsExperience; }
    public void setYearsExperience(int yearsExperience) { this.yearsExperience = yearsExperience; }
}
```

```java
package com.rikkei.hr.repository;

import com.rikkei.hr.entity.Candidate;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.Optional;

@Repository
public interface CandidateRepository extends JpaRepository<Candidate, Long> {
    Optional<Candidate> findByEmail(String email);
}
```

---

### C. Service `CandidateETLService` (Triển khai luồng ETL)

```java
package com.rikkei.hr.service;

import com.rikkei.hr.dto.CandidateExtraction;
import com.rikkei.hr.entity.Candidate;
import com.rikkei.hr.repository.CandidateRepository;
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.ai.chat.prompt.PromptTemplate;
import org.springframework.ai.converter.BeanOutputConverter;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.util.StringUtils;

import java.util.Map;
import java.util.regex.Pattern;

@Service
public class CandidateETLService {

    private static final Pattern EMAIL_PATTERN = 
            Pattern.compile("^[A-Za-z0-9+_.-]+@[A-Za-z0-9.-]+$");

    private final ChatModel chatModel;
    private final CandidateRepository candidateRepository;

    public CandidateETLService(ChatModel chatModel, CandidateRepository candidateRepository) {
        this.chatModel = chatModel;
        this.candidateRepository = candidateRepository;
    }

    /**
     * Luồng xử lý chính ETL. 
     * Lưu ý: Phương thức này KHÔNG bọc @Transactional để tránh giữ DB Connection trong lúc chờ API LLM.
     */
    public Candidate processResume(String resumeText) {
        // 1. EXTRACT & TRANSFORM: Gọi API LLM bóc tách văn bản thô
        CandidateExtraction extraction = extractFromLLM(resumeText);

        // 2. VALIDATION: Kiểm tra tính hợp lệ dữ liệu nghiệp vụ
        validateCandidateData(extraction);

        // 3. LOAD: Lưu thông tin xuống Database (Chỉ mở Transaction ngắn tại đây)
        return saveCandidateToDatabase(extraction);
    }

    private CandidateExtraction extractFromLLM(String resumeText) {
        BeanOutputConverter<CandidateExtraction> converter = new BeanOutputConverter<>(CandidateExtraction.class);

        String promptText = """
                [SYSTEM ROLE]
                Bạn là một hệ thống REST API parser trích xuất CV ứng viên cho Rikkei Academy. 

                [STRICT CONSTRAINTS]
                1. CHỈ TRẢ VỀ CHUỖI JSON THUẦN (PURE RAW JSON).
                2. KHÔNG bọc trong thẻ markdown ```json ``` hay lời chào/lời kết.
                3. Ký tự đầu tiên PHẢI LÀ '{' và ký tự cuối cùng PHẢI LÀ '}'.

                [INPUT RESUME TEXT]
                ---
                {resumeText}
                ---

                [OUTPUT FORMAT INSTRUCTIONS]
                {formatInstructions}
                """;

        PromptTemplate template = new PromptTemplate(promptText);
        Prompt prompt = template.create(Map.of(
                "resumeText", resumeText,
                "formatInstructions", converter.getFormatInstructions()
        ));

        String rawResponse = chatModel.call(prompt).getResult().getOutput().getText();
        return converter.convert(rawResponse);
    }

    private void validateCandidateData(CandidateExtraction data) {
        if (data == null) {
            throw new IllegalArgumentException("Dữ liệu bóc tách từ LLM bị null");
        }

        // Validation 1: Kiểm tra Họ và Tên không được trống
        if (!StringUtils.hasText(data.fullName())) {
            throw new IllegalArgumentException("Validation Error: Họ và tên ứng viên không được để trống.");
        }

        // Validation 2: Kiểm tra Email đúng định dạng Regex
        if (!StringUtils.hasText(data.email()) || !EMAIL_PATTERN.matcher(data.email()).matches()) {
            throw new IllegalArgumentException("Validation Error: Email không hợp lệ: " + data.email());
        }

        // Validation 3: Số năm kinh nghiệm phải >= 0
        if (data.yearsExperience() < 0) {
            throw new IllegalArgumentException("Validation Error: Số năm kinh nghiệm không thể nhỏ hơn 0.");
        }
    }

    @Transactional
    protected Candidate saveCandidateToDatabase(CandidateExtraction data) {
        Candidate candidate = new Candidate(
                data.fullName(),
                data.phone(),
                data.email(),
                data.skills(),
                data.yearsExperience()
        );
        return candidateRepository.save(candidate);
    }
}
```

---

## 4. Minh Chứng Chạy Thực Tế (Text Log)

```text
==================================== PROMPT SENT TO LLM ====================================
[SYSTEM ROLE]
Bạn là một hệ thống REST API parser trích xuất CV ứng viên cho Rikkei Academy. 

[STRICT CONSTRAINTS]
1. CHỈ TRẢ VỀ CHUỖI JSON THUẦN (PURE RAW JSON).
2. KHÔNG bọc trong thẻ markdown ```json ``` hay lời chào/lời kết.
3. Ký tự đầu tiên PHẢI LÀ '{' và ký tự cuối cùng PHẢI LÀ '}'.

[INPUT RESUME TEXT]
---
HỌ VÀ TÊN: Nguyễn Văn Nam
Email: nam.nguyen@rikkeisoft.com | Số điện thoại: 0987654321
TÓM TẮT: Kỹ sư phần mềm Java Backend với hơn 4 năm kinh nghiệm phát triển hệ thống Microservices.
KỸ NĂNG: Java, Spring Boot, Spring Data JPA, PostgreSQL, Docker, Redis, REST API.
---

[OUTPUT FORMAT INSTRUCTIONS]
The output should be formatted as a JSON instance that conforms to the JSON schema below.
Here is the output schema:
{"type":"object","properties":{"fullName":{"type":"string"},"phone":{"type":"string"},"email":{"type":"string"},"skills":{"type":"array","items":{"type":"string"}},"yearsExperience":{"type":"integer"}},"required":["fullName","phone","email","skills","yearsExperience"]}
===========================================================================================

================================== RAW AI OUTPUT RETURNED ==================================
{
  "fullName": "Nguyễn Văn Nam",
  "phone": "0987654321",
  "email": "nam.nguyen@rikkeisoft.com",
  "skills": [
    "Java",
    "Spring Boot",
    "Spring Data JPA",
    "PostgreSQL",
    "Docker",
    "Redis",
    "REST API"
  ],
  "yearsExperience": 4
}
===========================================================================================
```

### Đánh giá kiểm thử:
1. LLM bóc tách JSON chính xác các trường: `fullName`, `phone`, `email`, danh sách `skills`, và `yearsExperience: 4`.
2. Hàm `validateCandidateData()` kiểm tra chuỗi thành công.
3. `saveCandidateToDatabase()` lưu thành công thông tin ứng viên vào bảng `candidates` của PostgreSQL mà không bị treo connection pool.
