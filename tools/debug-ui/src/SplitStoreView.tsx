import { useQuery } from '@tanstack/react-query';
import { ReactNode } from 'react';
import { fetchSplitStoreInfo } from './api';
import './SplitStoreView.scss';

type SplitStoreViewProps = {
    addr: string;
};

export const SplitStoreView = ({ addr }: SplitStoreViewProps) => {
    const {
        data: response,
        error,
        isLoading,
    } = useQuery(['splitStoreInfo', addr], () => fetchSplitStoreInfo(addr));

    if (isLoading) {
        return <div>Loading...</div>;
    }
    if (error) {
        return <div className="error">{(error as Error).stack}</div>;
    }

    const info = response?.status_response.SplitStoreStatus;
    return (
        <div className="split-store-view">
            <h1>Split Store</h1>
            <ul>
                <li>
                    Head height: <Value value={info?.head_height} />
                </li>
                <li>
                    Final head height: <Value value={info?.final_head_height} />
                </li>
                <li>
                    Cold head height: <Value value={info?.cold_head_height} />
                </li>
                <li>
                    Hot db kind: <Value value={info?.hot_db_kind} />
                </li>
            </ul>
        </div>
    );
};

const Value = ({ value }: { value: number | string | null | undefined }): ReactNode => {
    if (value == null) {
        return <span className="none">none</span>;
    }
    return <span className="value">{value}</span>;
};
