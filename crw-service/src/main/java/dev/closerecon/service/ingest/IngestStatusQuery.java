package dev.closerecon.service.ingest;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import org.springframework.stereotype.Component;

@Component
public class IngestStatusQuery {
    private final IngestStateService ingest;
    public IngestStatusQuery(IngestStateService ingest){this.ingest=ingest;}
    public Map<String,String> sourceStates(String fund,LocalDate date){return ingest.sourceStates(fund,date);}
    public List<Map<String,Object>> openBlockingIssues(String fund,LocalDate date){return ingest.openBlockingIssues(fund,date);}
    public List<String> pendingInputReasons(String fund,String reconType,LocalDate date){return ingest.pendingInputReasons(fund,reconType,date);}
}
