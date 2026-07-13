package dev.seabird;

import java.io.IOException;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import org.apache.commons.lang3.time.StopWatch;

import de.siegmar.fastcsv.reader.CsvReader;
import de.siegmar.fastcsv.reader.CsvRecord;
import de.siegmar.fastcsv.reader.FieldMismatchStrategy;
import lombok.extern.slf4j.Slf4j;

/**
 * Utility class for parsing eBird personal data CSV export files.
 */
@Slf4j
public final class EbirdCsvParser 
{	
	private EbirdCsvParser () {}
	
	/**
	 * Specifies whether CSV records should be pre-sorted before being processed.
	 */
	public enum PreSort
	{
		/** Process records in the order they appear in the file, without sorting. */
		NONE,

		/** Read all records into memory first and sort them by observation date/time before processing. */
		DATE
	}
	
	private static final DateTimeFormatter timeFormatter = DateTimeFormatter.ofPattern("hh:mm a");
	
	private static final AtomicInteger linesProcessed = new AtomicInteger(0);	
	
	/**
	 * Extracts a sortable {@link LocalDateTime} from a raw CSV record, combining the
	 * observation date (field 11) and observation time (field 12).
	 * <p>
	 * If the time field is blank, the time defaults to midnight. The header row
	 * (line number 1) is given a value of {@link LocalDateTime#MIN} so that it
	 * sorts first and can be easily identified/skipped downstream.
	 * <p>
	 * Used as the sort key when {@link PreSort#DATE} is requested in
	 * {@link #parseCsv(Path, Consumer, PreSort)}.
	 *
	 * @param record the raw CSV record to extract a date/time from
	 * @return the parsed observation date/time, or {@link LocalDateTime#MIN} for the header row
	 */
	private static LocalDateTime parseSubDate(CsvRecord record)
	{
		if (record.getStartingLineNumber()== 1l)
            return LocalDateTime.MIN; 
		
		LocalTime obsTime;
		if (record.getField(12).isBlank())
			obsTime = LocalTime.MIDNIGHT;
		else
			obsTime = LocalTime.parse(record.getField(12),timeFormatter);
		
		return LocalDate.parse(record.getField(11)).atTime(obsTime);
	}	
	
	/**
	 * Converts a single raw CSV record into an {@link EbirdCsvRow}.
	 * <p>
	 * Maps each column by fixed field index to the corresponding property:
	 * submission ID, common/scientific name, taxonomic order, count, subnational
	 * codes/names, location ID/name, coordinates, date, time, protocol, duration,
	 * complete-checklist flag, distance, area, party size, and breeding code.
	 * <p>
	 * The header row (line number 1) is skipped and returns {@code null}. Several
	 * trailing fields (distance, area, party size, breeding code, asset IDs) are
	 * only present in newer eBird export formats and are only parsed if the
	 * record actually contains that many fields; otherwise they are left unset.
	 * The duration field defaults to {@code 0} rather than {@code null} if blank.
	 * Asset IDs are parsed from a space-separated string (field 22) into a list
	 * of {@link Long} values.
	 *
	 * @param record the raw CSV record to convert
	 * @return the parsed {@link EbirdCsvRow}, or {@code null} if {@code record} is the header row
	 */
	private static EbirdCsvRow parseCsvLine(CsvRecord record) 
	{
	    if (record.getStartingLineNumber() == 1l)
	        return null; // skip the header

	    EbirdCsvRow row = new EbirdCsvRow();

	    row.setSubId(record.getField(0));
	    row.setCommonName(record.getField(1));
	    row.setSciName(record.getField(2));
	    row.setTaxonOrder(Double.valueOf(record.getField(3)));
	    row.setCount(record.getField(4));
	    row.setSubnat1Code(record.getField(5));
	    row.setSubnat2Name(record.getField(6));
	    row.setLocId(record.getField(7));
	    row.setLocName(record.getField(8));
	    row.setLat(Double.valueOf(record.getField(9)));
	    row.setLng(Double.valueOf(record.getField(10)));
	    row.setDate(LocalDate.parse(record.getField(11))); // Date format is ISO-8601 (yyyy-MM-dd)
	    
	    if (!record.getField(12).isBlank())
	    	row.setTime(LocalTime.parse(record.getField(12),timeFormatter));
	    
	    row.setProtocol(record.getField(13));
	    
		if (!record.getField(14).isBlank())
			row.setDuration(Integer.valueOf(record.getField(14)));
		else
			row.setDuration(0);
	    
		row.setCompleteChecklist(record.getField(15).equals("1"));

		int fieldCount = record.getFieldCount();
	    if (fieldCount > 16 && !record.getField(16).isBlank()) {
	        row.setDistanceKm(Double.valueOf(record.getField(16)));
	    }

	    if (fieldCount > 17 && !record.getField(17).isBlank()) {
	        row.setAreaHa(Double.valueOf(record.getField(17)));
	    }

	    if (fieldCount > 18 && !record.getField(18).isBlank())
	    	row.setPartySize(Integer.valueOf(record.getField(18)));
	    
	    if (fieldCount > 19)
	    	row.setBreedingCode(record.getField(19));

	    // Parsing the space-separated String into a List of Long values
	    if (fieldCount > 22) {
	        String assetIdsString = record.getField(22);
	        List<Long> assetIds = Arrays.stream(assetIdsString.split(" "))
	                .map(Long::valueOf)
	                .toList();
	        row.setAssetIds(assetIds);
	    }
	    
	    return row;
	}	
	
	/**
	 * Parses an eBird CSV export file, converting each data row into an {@link EbirdCsvRow}
	 * and passing it to the supplied {@code rowProcessor} for handling.
	 * <p>
	 * The file is read using a {@link CsvReader} configured to ignore mismatched field counts.
	 * If {@code preSort} is {@link PreSort#DATE}, all records are first read into memory and
	 * sorted by their parsed observation date/time (see {@link EbirdCsvParser#parseSubDate})
	 * before being processed; otherwise, records are streamed and processed in file order
	 * without loading the entire file into memory.
	 * <p>
	 * The header row (which does not parse into a valid {@link EbirdCsvRow}) is skipped
	 * automatically. The number of successfully processed rows is tracked via
	 * {@code linesProcessed} and logged, along with elapsed processing time, once parsing
	 * completes.
	 *
	 * @param csvFile the path to the eBird CSV file to parse
	 * @param rowProcessor a callback invoked once for each parsed, non-header data row
	 * @param preSort whether the records should be sorted by date/time before processing
	 *                (loading all records into memory), or processed in streaming file order
	 * @throws IOException if the CSV file cannot be read or parsed
	 */
	public static void parseCsv(Path csvFile,Consumer<EbirdCsvRow> rowProcessor,PreSort preSort) throws IOException
	{
		log.info("Parsing " + csvFile + " ...");
		
		linesProcessed.set(0);
		
		try (CsvReader<CsvRecord> csvParser = CsvReader.builder().missingFieldStrategy(FieldMismatchStrategy.IGNORE).ofCsvRecord(csvFile)) 
		{
			StopWatch stopwatch = StopWatch.createStarted();
			
			@SuppressWarnings("resource")
			Iterable<CsvRecord> recordsIterable = csvParser;
			if (PreSort.DATE == preSort)
			{
				// Read all lines and sort by date and time columns
				List<CsvRecord> recordsList = csvParser.stream().collect(Collectors.toList());
				recordsList.sort(Comparator.comparing(EbirdCsvParser::parseSubDate));
				log.debug("Read and sorted " + (recordsList.size()-1) + " eBird observations in " + stopwatch.getTime(TimeUnit.SECONDS) + " seconds");
				recordsIterable = recordsList;
			}				
			
			final Consumer<CsvRecord> CsvRecordConsumer = new Consumer<CsvRecord>() {
			    @Override
			    public void accept(CsvRecord record) 
			    {
			    	EbirdCsvRow row = parseCsvLine(record);
			    	if (row == null) //header row
			    		return;  
			    	
			    	rowProcessor.accept(row);
					linesProcessed.getAndIncrement();
			    }
			};	
			
			recordsIterable.forEach(CsvRecordConsumer);

			stopwatch.stop();
			
			log.info("Processed " + linesProcessed.get() + " eBird observations in " + stopwatch.getTime(TimeUnit.SECONDS) + " seconds");
		}
	}
	
	/**
	 * Parses a CSV file with no pre-sorting, and applies the given row processor to each CSV record.
	 *
	 * @param csvFile The path to the CSV file to be parsed.
	 * @param rowProcessor The consumer function to be applied to each parsed CSV row.
	 * @throws IOException If an I/O error occurs while reading the CSV file.
	 */
	public static void parseCsv(Path csvFile,Consumer<EbirdCsvRow> rowProcessor) throws IOException
	{
		parseCsv(csvFile,rowProcessor,PreSort.NONE);		
	}
	
}
