package dev.seabird;

import java.io.IOException;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Stream;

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
	 * Specifies whether rows should be sorted before being processed.
	 */
	public enum PreSort
	{
		/** Process rows in file order. */
		NONE,

		/** Read all rows into memory and sort by observation date/time. */
		DATE
	}

	private static final DateTimeFormatter timeFormatter = DateTimeFormatter.ofPattern("hh:mm a", Locale.US);

	/**
	 * Parses an eBird CSV export, passing each data row to the row processor.
	 *
	 * @param csvFile the file to parse
	 * @param rowProcessor called once for each data row
	 * @param preSort whether to sort rows by date/time, which loads them all into memory
	 * @throws IOException if the file cannot be opened
	 * @throws java.io.UncheckedIOException if reading fails during iteration
	 */
	public static void parseCsv(Path csvFile,Consumer<EbirdCsvRow> rowProcessor,PreSort preSort) throws IOException
	{
		log.info("Parsing {} ...", csvFile);

		var processed = new AtomicInteger();
		var stopwatch = StopWatch.createStarted();

		try (CsvReader<CsvRecord> csvParser = CsvReader.builder().missingFieldStrategy(FieldMismatchStrategy.IGNORE).ofCsvRecord(csvFile))
		{
			Stream<EbirdCsvRow> rows = csvParser.stream()
					.skip(1) // header
					.map(EbirdCsvParser::parseCsvLine);

			if (preSort == PreSort.DATE)
				rows = rows.sorted(Comparator.comparing(EbirdCsvRow::dateTime));

			rows.forEachOrdered(row -> {
				rowProcessor.accept(row);
				processed.incrementAndGet();
			});
		}

		log.info("Processed {} eBird observations in {} seconds", processed.get(), stopwatch.getTime(TimeUnit.SECONDS));
	}

	/**
	 * Parses an eBird CSV export in file order.
	 *
	 * @param csvFile the file to parse
	 * @param rowProcessor called once for each data row
	 * @throws IOException if the file cannot be opened
	 */
	public static void parseCsv(Path csvFile,Consumer<EbirdCsvRow> rowProcessor) throws IOException
	{
		parseCsv(csvFile,rowProcessor,PreSort.NONE);
	}
	
	/** Returns null if the field is absent or blank. */
	private static <T> T optional(CsvRecord record, int index, Function<String, T> converter)
	{
		if (index >= record.getFieldCount() || record.getField(index).isBlank())
			return null;

		return converter.apply(record.getField(index));
	}
	
	private static List<Long> parseIds(String value)
	{
		return Arrays.stream(value.strip().split("\\s+"))
				.map(Long::valueOf)
				.toList();
	}

	private static EbirdCsvRow parseCsvLine(CsvRecord record)
	{
		Integer duration = optional(record, 14, Integer::valueOf);

		return EbirdCsvRow.builder()
				.subId(record.getField(0))
				.commonName(record.getField(1))
				.sciName(record.getField(2))
				.taxonOrder(Double.parseDouble(record.getField(3)))
				.count(record.getField(4))
				.subnat1Code(record.getField(5))
				.subnat2Name(record.getField(6))
				.locId(record.getField(7))
				.locName(record.getField(8))
				.lat(Double.parseDouble(record.getField(9)))
				.lng(Double.parseDouble(record.getField(10)))
				.date(LocalDate.parse(record.getField(11)))
				.time(optional(record, 12, s -> LocalTime.parse(s, timeFormatter)))
				.protocol(record.getField(13))
				.duration(duration == null ? 0 : duration)
				.completeChecklist(record.getField(15).equals("1"))
				.distanceKm(optional(record, 16, Double::valueOf))
				.areaHa(optional(record, 17, Double::valueOf))
				.partySize(optional(record, 18, Integer::valueOf))
				.breedingCode(optional(record, 19, Function.identity()))
				.assetIds(optional(record, 22, EbirdCsvParser::parseIds))
				.build();
	}
	
}