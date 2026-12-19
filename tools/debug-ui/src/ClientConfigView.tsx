import { useQuery } from '@tanstack/react-query';
import { fetchClientConfig } from './api';
import './ClientConfigView.scss';

type ClientConfigViewProps = {
    addr: string;
};

export const ClientConfigView = ({ addr }: ClientConfigViewProps) => {
    const {
        data: config,
        error,
        isLoading,
    } = useQuery(['clientConfig', addr], () => fetchClientConfig(addr));

    if (isLoading) {
        return <div>Loading...</div>;
    }
    if (error) {
        return <div className="error">{(error as Error).stack}</div>;
    }

    return (
        <div className="client-config-view">
            <h1>Client Config</h1>
            <pre>{JSON.stringify(config, null, 2)}</pre>
        </div>
    );
};
