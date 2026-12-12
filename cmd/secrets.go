package cmd

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"

	"github.com/openchami/magellan/internal/format"
	"github.com/openchami/magellan/internal/insecure"
	"github.com/openchami/magellan/pkg/secrets"
	"github.com/rs/zerolog/log"
	"github.com/spf13/cobra"
)

// CLI state for the `secrets` subcommands. The --file flag is shared through
// secretsCommandFile; the global secretsFile is deliberately separate so the
// secrets management commands cannot clobber another command's store path.
var (
	secretsCommandFile    string
	secretsListFormat     format.DataFormat = format.FORMAT_LIST
	secretsStoreInputFile string
	secretsStoreFormat    format.DataFormat = format.FORMAT_JSON
)

// secretsFile is the conventional node-secrets path shared by the BMC-facing
// commands (collect, crawl, power, serve). It defaults to secrets.json on
// commands that register their own --secrets-file flag.
var secretsFile string

// secretsCmd groups the credential management subcommands.
var secretsCmd = &cobra.Command{
	Use:   "secrets",
	Short: "Manage BMC credentials in a local file or secret manager",
	Long: `Manage BMC credentials stored in the local encrypted secrets file or a
remote OpenBao/Vault KV v2 engine. The local backend requires MASTER_KEY; see
'magellan secrets generatekey'.`,
}

// secretsGenerateKeyCmd prints a fresh hex-encoded 32-byte master key.
var secretsGenerateKeyCmd = &cobra.Command{
	Use:   "generatekey",
	Short: "Generate a new 32-byte master key (hex) for the local secrets file",
	Args:  cobra.NoArgs,
	Run: func(cmd *cobra.Command, args []string) {
		key, err := secrets.GenerateMasterKey()
		if err != nil {
			log.Fatal().Err(err).Msg("failed to generate master key")
		}
		fmt.Fprintln(cmd.OutOrStdout(), key)
	},
}

// secretsListCmd lists secret IDs only — never values.
var secretsListCmd = &cobra.Command{
	Use:   "list",
	Short: "List secret IDs stored in the configured store",
	Args:  cobra.NoArgs,
	Run: func(cmd *cobra.Command, args []string) {
		store, err := openSecretStore(secretsCommandFile)
		if err != nil {
			log.Fatal().Err(err).Msg("failed to open credential store")
		}
		closeIfPossible(store)
		ids, err := listSecretIDs(store)
		if err != nil {
			log.Fatal().Err(err).Msg("failed to list secrets")
		}
		switch secretsListFormat {
		case format.FORMAT_JSON, format.FORMAT_YAML:
			output, err := format.MarshalData(ids, secretsListFormat)
			if err != nil {
				log.Fatal().Err(err).Msg("failed to marshal secret IDs")
			}
			fmt.Fprint(cmd.OutOrStdout(), string(output))
		default:
			for _, id := range ids {
				fmt.Fprintln(cmd.OutOrStdout(), id)
			}
		}
	},
}

// secretsRetrieveCmd prints the value stored under one ID.
var secretsRetrieveCmd = &cobra.Command{
	Use:   "retrieve secret_id",
	Short: "Retrieve a credential by ID from the configured store",
	Args:  cobra.ExactArgs(1),
	Run: func(cmd *cobra.Command, args []string) {
		store, err := openSecretStore(secretsCommandFile)
		if err != nil {
			log.Fatal().Err(err).Msg("failed to open credential store")
		}
		defer closeIfPossible(store)
		value, err := store.GetSecretByID(args[0])
		if err != nil {
			log.Fatal().Err(err).Msg("failed to retrieve secret")
		}
		fmt.Fprintln(cmd.OutOrStdout(), value)
	},
}

// secretsStoreCmd writes a credential, accepting the value inline or from an
// input file (-i/--input-file).
var secretsStoreCmd = &cobra.Command{
	Use:   "store secret_id [data]",
	Short: "Store a credential under an ID in the configured store",
	Args:  cobra.RangeArgs(1, 2),
	Run: func(cmd *cobra.Command, args []string) {
		var data string
		switch {
		case secretsStoreInputFile != "":
			raw, err := os.ReadFile(secretsStoreInputFile)
			if err != nil {
				log.Fatal().Err(err).Msg("failed to read input file")
			}
			data = strings.TrimSpace(string(raw))
		case len(args) == 2:
			data = args[1]
		default:
			log.Fatal().Msg("provide credential data as an argument or via --input-file")
		}
		store, err := openSecretStore(secretsCommandFile)
		if err != nil {
			log.Fatal().Err(err).Msg("failed to open credential store")
		}
		defer closeIfPossible(store)
		if err := store.StoreSecretByID(args[0], data); err != nil {
			log.Fatal().Err(err).Msg("failed to store secret")
		}
	},
}

// secretsRemoveCmd deletes one or more credentials by ID.
var secretsRemoveCmd = &cobra.Command{
	Use:   "remove secret_id...",
	Short: "Remove credentials by ID from the configured store",
	Args:  cobra.MinimumNArgs(1),
	Run: func(cmd *cobra.Command, args []string) {
		store, err := openSecretStore(secretsCommandFile)
		if err != nil {
			log.Fatal().Err(err).Msg("failed to open credential store")
		}
		defer closeIfPossible(store)
		for _, id := range args {
			if err := store.RemoveSecretByID(id); err != nil {
				log.Fatal().Err(err).Str("id", id).Msg("failed to remove secret")
			}
		}
	},
}

// listSecretIDs extracts sorted IDs from any SecretStore, using the typed
// ListIDs method when the backend provides one.
func listSecretIDs(store secrets.SecretStore) ([]string, error) {
	type idLister interface{ ListIDs() ([]string, error) }
	if l, ok := store.(idLister); ok {
		return l.ListIDs()
	}
	values, err := store.ListSecrets()
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(values))
	for id := range values {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids, nil
}

// isValidCredsJSON reports whether raw is a credential JSON document with both
// a non-empty username and password. It validates stored/input credentials
// before they reach the secret store.
func isValidCredsJSON(raw string) bool {
	var creds struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if err := json.Unmarshal([]byte(raw), &creds); err != nil {
		return false
	}
	return creds.Username != "" && creds.Password != ""
}

// closeIfPossible releases resources held by remote/encapsulated stores;
// static and local stores are no-ops.
func closeIfPossible(store secrets.SecretStore) {
	if closer, ok := store.(interface{ Close() error }); ok {
		if err := closer.Close(); err != nil {
			log.Warn().Err(err).Msg("failed to close credential store")
		}
	}
}

func init() {
	// The --file flag is shared by every secrets subcommand and defaults to the
	// conventional secrets.json. It only affects the local backend.
	secretsCmd.PersistentFlags().StringVar(&secretsCommandFile, "file", "secrets.json",
		"Path to the local encrypted secrets file (local backend only)")
	// TLS flags must be persistent so every subcommand inherits them (the tests
	// look them up via InheritedFlags). The insecure flag has no shorthand here:
	// -i is reserved for the store subcommand's --input-file flag.
	secretsCmd.PersistentFlags().Var(&insecureScope, "insecure",
		"Skip TLS verification for the secret manager (secrets scope), BMC connections (bmc scope), both, or none")
	if flag := secretsCmd.PersistentFlags().Lookup("insecure"); flag != nil {
		flag.NoOptDefVal = string(insecure.BMC)
		checkRegisterFlagCompletionError(secretsCmd.RegisterFlagCompletionFunc("insecure", completionInsecureScope))
	}
	secretsCmd.PersistentFlags().StringVar(&cacertPath, "cacert", "", "Path to a CA certificate bundle")

	secretsListCmd.Flags().VarP(&secretsListFormat, "output-format", "F", "Set the output format (list|json|yaml)")
	checkRegisterFlagCompletionError(secretsListCmd.RegisterFlagCompletionFunc("output-format", completionFormatData))

	secretsStoreCmd.Flags().VarP(&secretsStoreFormat, "input-format", "f", "Set the input data format (json|yaml)")
	secretsStoreCmd.Flags().StringVarP(&secretsStoreInputFile, "input-file", "i", "", "Read the credential to store from this file instead of an argument")
	checkRegisterFlagCompletionError(secretsStoreCmd.RegisterFlagCompletionFunc("input-format", completionFormatData))

	secretsCmd.AddCommand(
		secretsGenerateKeyCmd,
		secretsListCmd,
		secretsRetrieveCmd,
		secretsStoreCmd,
		secretsRemoveCmd,
	)
	rootCmd.AddCommand(secretsCmd)
}
