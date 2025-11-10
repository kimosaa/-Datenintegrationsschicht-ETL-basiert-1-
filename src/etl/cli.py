"""Command-line interface for ETL framework."""
import click
import sys
from pathlib import Path

from etl.config.config_loader import ConfigLoader, create_sample_config
from etl.orchestration.pipeline_factory import PipelineFactory
from etl.monitoring.metrics import MetricsCollector


@click.group()
@click.version_option(version='1.0.0')
def cli():
    """ETL Data Integration Layer CLI."""
    pass


@cli.command()
@click.option('--config', '-c', required=True, help='Path to pipeline configuration file')
@click.option('--target', '-t', help='Override target destination')
@click.option('--extract-query', '-q', help='Custom extraction query (JSON)')
@click.option('--enable-metrics/--no-metrics', default=True, help='Enable Prometheus metrics')
def run(config, target, extract_query, enable_metrics):
    """Run an ETL pipeline."""
    try:
        click.echo(f"Loading configuration: {config}")

        # Load configuration
        config_loader = ConfigLoader()
        pipeline_config = config_loader.load_pipeline_config(config)

        click.echo(f"Pipeline: {pipeline_config.name}")
        click.echo(f"Description: {pipeline_config.description}")

        # Create pipeline
        factory = PipelineFactory()
        pipeline = factory.create_from_config(pipeline_config)

        # Setup metrics
        metrics = None
        execution_id = None
        if enable_metrics:
            metrics = MetricsCollector(enable_prometheus=True)
            execution_id = metrics.start_pipeline(pipeline_config.name)

        click.echo("Starting pipeline execution...")

        # Run pipeline
        result = pipeline.run(
            extract_query=extract_query,
            target=target or pipeline_config.loader.target
        )

        # Update metrics
        if metrics and execution_id:
            metrics.update_metrics(
                execution_id,
                extracted=result.get("records_extracted", 0),
                transformed=result.get("records_transformed", 0),
                loaded=result.get("records_loaded", 0)
            )
            metrics.complete_pipeline(execution_id, status="success")

        click.echo("\n✅ Pipeline completed successfully!")
        click.echo(f"  Records extracted: {result.get('records_extracted', 0)}")
        click.echo(f"  Records transformed: {result.get('records_transformed', 0)}")
        click.echo(f"  Records loaded: {result.get('records_loaded', 0)}")

        return 0

    except Exception as e:
        if metrics and execution_id:
            metrics.record_error(execution_id, e)
            metrics.complete_pipeline(execution_id, status="failed")

        click.echo(f"\n❌ Pipeline failed: {str(e)}", err=True)
        return 1


@cli.command()
@click.option('--config', '-c', required=True, help='Path to pipeline configuration file')
def validate(config):
    """Validate a pipeline configuration."""
    try:
        click.echo(f"Validating configuration: {config}")

        config_loader = ConfigLoader()
        pipeline_config = config_loader.load_pipeline_config(config)

        # Validate configuration
        config_loader.validate_config(pipeline_config)

        click.echo("✅ Configuration is valid!")
        click.echo(f"  Pipeline: {pipeline_config.name}")
        click.echo(f"  Connector: {pipeline_config.connector.type}")
        click.echo(f"  Transformers: {len(pipeline_config.transformers)}")
        click.echo(f"  Loader: {pipeline_config.loader.type}")

        return 0

    except Exception as e:
        click.echo(f"❌ Configuration is invalid: {str(e)}", err=True)
        return 1


@cli.command()
@click.option('--output', '-o', required=True, help='Output file path')
@click.option('--format', '-f', type=click.Choice(['yaml', 'json']), default='yaml',
              help='Configuration format')
def init(output, format):
    """Create a sample pipeline configuration."""
    try:
        extension = '.yaml' if format == 'yaml' else '.json'
        if not output.endswith(extension):
            output += extension

        create_sample_config(output)
        click.echo(f"✅ Sample configuration created: {output}")
        return 0

    except Exception as e:
        click.echo(f"❌ Failed to create configuration: {str(e)}", err=True)
        return 1


@cli.command()
@click.option('--directory', '-d', default='config/pipelines', help='Configuration directory')
def list(directory):
    """List available pipeline configurations."""
    try:
        config_loader = ConfigLoader(config_dir=directory)
        configs = config_loader.load_multiple_configs("*.yaml")

        if not configs:
            click.echo("No pipeline configurations found.")
            return 0

        click.echo(f"Found {len(configs)} pipeline(s):\n")

        for config in configs:
            click.echo(f"  • {config.name}")
            click.echo(f"    Description: {config.description or 'N/A'}")
            click.echo(f"    Schedule: {config.schedule or 'Manual'}")
            click.echo(f"    Connector: {config.connector.type}")
            click.echo(f"    Loader: {config.loader.type}")
            click.echo()

        return 0

    except Exception as e:
        click.echo(f"❌ Failed to list configurations: {str(e)}", err=True)
        return 1


@cli.command()
def version():
    """Show version information."""
    click.echo("ETL Data Integration Layer v1.0.0")
    click.echo("Python-based ETL framework for heterogeneous data sources")


def main():
    """Main entry point."""
    sys.exit(cli())


if __name__ == '__main__':
    main()
