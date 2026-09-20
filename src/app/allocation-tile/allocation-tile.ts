import { Component, input } from '@angular/core';
import { Allocation } from '../allocation';

@Component({
  selector: 'app-allocation-tile',
  imports: [],
  templateUrl: './allocation-tile.html',
  styleUrl: './allocation-tile.scss'
})
export class AllocationTile {

  allocation = input.required<Allocation>();
} 
