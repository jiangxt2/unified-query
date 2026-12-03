import com.portofino.unifiedquery.config.DorisConfig;
import com.portofino.unifiedquery.connector.DorisEngine$;
import com.portofino.unifiedquery.utils.EngineUtils;
import com.portofino.unifiedquery.utils.EngineUtilsJava;

public final class QueryDoris {
    public static void main(String[] args) {
        DorisConfig config = new DorisConfig(
            System.getenv("DORIS_HOST"), System.getenv("DORIS_PORT"),
            System.getenv("DORIS_USERNAME"), System.getenv("DORIS_PASSWORD"),
            System.getenv("DORIS_DATABASE"));

        EngineUtilsJava.register(DorisEngine$.MODULE$, config);
        try {
            String sql = "SELECT id FROM events WHERE event_type = ? ORDER BY id";
            String rows = EngineUtilsJava.query(
                DorisEngine$.MODULE$, sql, new Object[] {"click"});
            System.out.println(rows);
        } finally {
            EngineUtils.closeAllPools();
        }
    }
}
