package rmslearning.span;

import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamReader;
import java.io.ByteArrayInputStream;
import java.util.ArrayList;
import java.util.List;

/**
 * Pure parser for official MCX / CME SPAN 4.00 XML Risk Parameter Files ({@code *.spn}).
 *
 * <p>Deliberately decoupled from {@code RmsProcess}: parses raw {@code .spn} bytes into
 * immutable {@link SpanRiskArrayEntry} records that RMS loads into its internal in-memory state.
 */
public final class McxSpanRpfParser {

    public enum ProductType { FUT, OOF }

    /**
     * One contract's pre-computed 16-scenario SPAN risk array from an MCX {@code .spn} file.
     *
     * <p>{@code key()} matches contracts by {@code pfCode:FUT:maturity} or
     * {@code pfCode:OOF:maturity:C|P:strike}.
     */
    public record SpanRiskArrayEntry(
            String pfCode,
            ProductType productType,
            String maturity,       // YYYYMMDD (e.g., "20270205")
            String optType,        // "" for FUT, "C" or "P" for OOF
            long strikePrice,      // 0 for FUT
            long settlementPrice,
            long priceScanPerUnit,
            long[] riskArray16,    // 16 scenario loss values per quote unit (positive = loss for long)
            double compositeDelta
    ) {
        public String key() {
            if (productType == ProductType.FUT) {
                return pfCode + ":FUT:" + maturity;
            }
            return pfCode + ":OOF:" + maturity + ":" + optType + ":" + strikePrice;
        }
    }

    private McxSpanRpfParser() {}

    public static List<SpanRiskArrayEntry> parse(byte[] xmlBytes) {
        List<SpanRiskArrayEntry> results = new ArrayList<>();
        try {
            XMLInputFactory factory = XMLInputFactory.newInstance();
            factory.setProperty(XMLInputFactory.SUPPORT_DTD, false);
            XMLStreamReader r = factory.createXMLStreamReader(new ByteArrayInputStream(xmlBytes));

            boolean inFutPf = false, inOofPf = false;
            boolean inFut = false, inSeries = false, inOpt = false, inRa = false, inScanRate = false;
            String pfCode = "";
            String maturity = "";
            String optType = "";
            long strike = 0L;
            long price = 0L;
            long priceScan = 0L;
            double delta = 0.0;
            List<Long> raValues = new ArrayList<>(16);

            String currentTag = null;
            StringBuilder text = new StringBuilder();

            while (r.hasNext()) {
                int ev = r.next();
                if (ev == XMLStreamConstants.START_ELEMENT) {
                    currentTag = r.getLocalName();
                    text.setLength(0);
                    switch (currentTag) {
                        case "futPf" -> { inFutPf = true; pfCode = ""; }
                        case "oofPf" -> { inOofPf = true; pfCode = ""; }
                        case "fut" -> {
                            inFut = true; maturity = ""; price = 0; priceScan = 0; delta = 0;
                            raValues.clear();
                        }
                        case "series" -> { inSeries = true; maturity = ""; priceScan = 0; }
                        case "opt" -> {
                            inOpt = true; optType = ""; strike = 0; price = 0; delta = 0;
                            raValues.clear();
                        }
                        case "scanRate" -> inScanRate = true;
                        case "ra" -> { inRa = true; raValues.clear(); }
                    }
                } else if (ev == XMLStreamConstants.CHARACTERS || ev == XMLStreamConstants.CDATA) {
                    if (currentTag != null) {
                        text.append(r.getText());
                    }
                } else if (ev == XMLStreamConstants.END_ELEMENT) {
                    String tag = r.getLocalName();
                    String val = text.toString().trim();

                    if ((inFutPf || inOofPf) && !inFut && !inSeries && !inOpt && "pfCode".equals(tag) && pfCode.isEmpty()) {
                        pfCode = val;
                    } else if ((inFut || (inSeries && !inOpt)) && "pe".equals(tag)) {
                        maturity = val;
                    } else if (inScanRate && "priceScan".equals(tag)) {
                        priceScan = Math.round(Double.parseDouble(val));
                    } else if ((inFut || inOpt) && !inRa && "p".equals(tag)) {
                        price = Math.round(Double.parseDouble(val));
                    } else if (inOpt && !inRa && "o".equals(tag)) {
                        optType = val;
                    } else if (inOpt && !inRa && "k".equals(tag)) {
                        strike = Math.round(Double.parseDouble(val));
                    } else if (inRa && "a".equals(tag)) {
                        raValues.add(Math.round(Double.parseDouble(val)));
                    } else if (inRa && "d".equals(tag)) {
                        delta = Double.parseDouble(val);
                    }

                    switch (tag) {
                        case "scanRate" -> inScanRate = false;
                        case "ra" -> inRa = false;
                        case "fut" -> {
                            if (inFutPf && raValues.size() == 16) {
                                results.add(new SpanRiskArrayEntry(
                                        pfCode, ProductType.FUT, maturity, "", 0L,
                                        price, priceScan, toLongArray(raValues), delta));
                            }
                            inFut = false;
                        }
                        case "opt" -> {
                            if (inOofPf && raValues.size() == 16) {
                                results.add(new SpanRiskArrayEntry(
                                        pfCode, ProductType.OOF, maturity, optType, strike,
                                        price, priceScan, toLongArray(raValues), delta));
                            }
                            inOpt = false;
                        }
                        case "series" -> inSeries = false;
                        case "futPf" -> inFutPf = false;
                        case "oofPf" -> inOofPf = false;
                    }
                    currentTag = null;
                }
            }
            r.close();
        } catch (Exception e) {
            throw new IllegalArgumentException("Failed to parse MCX .spn XML", e);
        }
        return results;
    }

    private static long[] toLongArray(List<Long> values) {
        long[] arr = new long[values.size()];
        for (int i = 0; i < values.size(); i++) {
            arr[i] = values.get(i);
        }
        return arr;
    }
}
