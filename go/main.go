package main

import (
	"flag"
	"fmt"
	"os"
	"regexp"
	"strings"

	"github.com/sivann/kafkatop/internal/kafka"
	"github.com/sivann/kafkatop/internal/types"
	"github.com/sivann/kafkatop/internal/ui"
)

const version = "1.16-go"

func main() {
	// Parse command line flags
	params := types.Params{}

	showVersion := flag.Bool("version", false, "Show version and exit")
	flag.StringVar(&params.KafkaBroker, "kafka-broker", "localhost:9092", "Broker address (host:port)")
	flag.BoolVar(&params.TextMode, "text", false, "Disable rich text and color")
	flag.IntVar(&params.KafkaPollPeriod, "poll-period", 5, "Poll interval (sec) for rate calculations")
	flag.IntVar(&params.KafkaPollIterations, "poll-iterations", 15, "Refresh count before exiting (-1 for infinite)")
	flag.StringVar(&params.KafkaGroupExcludePattern, "group-exclude-pattern", "", "Exclude groups matching regex")
	flag.StringVar(&params.KafkaGroupFilterPattern, "group-filter-pattern", "", "Filter groups by regex")
	flag.BoolVar(&params.KafkaStatus, "status", false, "Report health as JSON and exit")
	flag.BoolVar(&params.KafkaSummary, "summary", false, "Display consumer groups, states, topics, partitions, and lags summary")
	flag.BoolVar(&params.KafkaSummaryJSON, "summary-json", false, "Display consumer groups, states, topics, partitions, and lags summary in JSON and exit")
	flag.BoolVar(&params.KafkaTopicInfo, "topicinfo", false, "Show topic metadata only (fast)")
	flag.BoolVar(&params.KafkaTopicInfoParts, "topicinfo-parts", false, "Show topic and partition metadata")
	flag.BoolVar(&params.KafkaOnlyIssues, "only-issues", false, "Show only groups with high lag/issues")
	flag.BoolVar(&params.Anonymize, "anonymize", false, "Anonymize topic and group names")
	flag.BoolVar(&params.KafkaShowEmptyGroups, "all", false, "Show all groups (including those with no members)")
	flag.StringVar(&params.ETACalculationMethod, "eta-method", "net-rate", "ETA calculation method: 'simple' (consumption rate only) or 'net-rate' (accounts for incoming rate)")
	flag.IntVar(&params.KafkaMaxConcurrent, "max-concurrent", 10, "Max concurrent API calls for lag calculation (0 or 1 = sequential, >1 = parallel)")
	flag.BoolVar(&params.UseInitialBrokerOnly, "use-initial-broker-only", false, "Use only initial broker address, ignore advertised addresses (useful for port forwarding to single-node Kafka; multi-node clusters may have limited functionality)")
	dnsMapFlag := flag.String("dns-map", "", "Custom DNS mappings: hostname1=ip1,hostname2=ip2 (e.g., broker-1.svc.cluster.local=10.227.1.111)")
	flag.BoolVar(&params.Debug, "debug", false, "Enable debug output")
	showTiming := flag.Bool("timing", false, "Show timing/profiling information for lag calculation and exit")
	flag.StringVar(&params.SASLMechanism, "sasl-mechanism", "", "SASL mechanism: plain, scram-sha-256, or scram-sha-512 (env: KAFKATOP_SASL_MECHANISM)")
	flag.StringVar(&params.SASLUsername, "sasl-username", "", "SASL username (env: KAFKATOP_SASL_USERNAME)")
	flag.StringVar(&params.SASLPassword, "sasl-password", "", "SASL password (prefer env KAFKATOP_SASL_PASSWORD to keep it out of the process list)")
	flag.BoolVar(&params.TLSEnabled, "tls", false, "Enable TLS (combine with SASL flags for SASL_SSL listeners)")
	flag.BoolVar(&params.TLSSkipVerify, "tls-skip-verify", false, "Skip TLS certificate verification (self-signed certs, port forwarding)")
	flag.StringVar(&params.TLSCAFile, "tls-ca-file", "", "Path to PEM file with CA certificate(s) for TLS verification")

	flag.Parse()

	// Environment variable fallbacks for SASL settings (flags take precedence)
	if params.SASLMechanism == "" {
		params.SASLMechanism = os.Getenv("KAFKATOP_SASL_MECHANISM")
	}
	if params.SASLUsername == "" {
		params.SASLUsername = os.Getenv("KAFKATOP_SASL_USERNAME")
	}
	if params.SASLPassword == "" {
		params.SASLPassword = os.Getenv("KAFKATOP_SASL_PASSWORD")
	}

	// Parse DNS mappings
	params.DNSMap = make(map[string]string)
	if *dnsMapFlag != "" {
		mappings := strings.Split(*dnsMapFlag, ",")
		for _, mapping := range mappings {
			parts := strings.SplitN(strings.TrimSpace(mapping), "=", 2)
			if len(parts) == 2 {
				hostname := strings.TrimSpace(parts[0])
				ip := strings.TrimSpace(parts[1])
				params.DNSMap[hostname] = ip
			}
		}
	}

	// Enable timing output if requested
	if *showTiming {
		params.TimingOutput = os.Stderr
	}

	if *showVersion {
		fmt.Println(version)
		os.Exit(0)
	}

	// Validate regex patterns
	if params.KafkaGroupExcludePattern != "" {
		if _, err := regexp.Compile(params.KafkaGroupExcludePattern); err != nil {
			fmt.Fprintf(os.Stderr, "Error: invalid exclude pattern: %v\n", err)
			os.Exit(1)
		}
	}
	if params.KafkaGroupFilterPattern != "" {
		if _, err := regexp.Compile(params.KafkaGroupFilterPattern); err != nil {
			fmt.Fprintf(os.Stderr, "Error: invalid filter pattern: %v\n", err)
			os.Exit(1)
		}
	}

	// Build and validate authentication settings
	auth := &kafka.AuthConfig{
		SASLMechanism: params.SASLMechanism,
		SASLUsername:  params.SASLUsername,
		SASLPassword:  params.SASLPassword,
		TLSEnabled:    params.TLSEnabled,
		TLSSkipVerify: params.TLSSkipVerify,
		TLSCAFile:     params.TLSCAFile,
	}
	if err := auth.Validate(); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}

	// Create Kafka admin client
	admin, err := kafka.NewAdminClient(params.KafkaBroker, params.UseInitialBrokerOnly, params.DNSMap, params.Debug, auth)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: failed to create admin client: %v\n", err)
		os.Exit(1)
	}
	defer admin.Close()

	// Handle different modes
	if params.KafkaTopicInfo || params.KafkaTopicInfoParts {
		if err := ui.ShowTopicInfo(admin, &params); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}
		return
	}

	if params.KafkaSummary {
		if err := ui.ShowSummary(admin, &params); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}
		return
	}

	if params.KafkaStatus {
		if err := ui.ShowStatus(admin, &params); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}
		return
	}

	if params.KafkaSummaryJSON {
		if err := ui.ShowSummaryJSON(admin, &params); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}
		return
	}

	if params.TextMode {
		if err := ui.ShowText(admin, &params); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}
		return
	}

	// Default: show rich UI
	if err := ui.ShowRich(admin, &params); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}
